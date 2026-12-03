"""Integration tests for the activity permit business.

Covers the ServerRuntime transactional rules (idempotent registration and
application, time gates, single-active-permit overlap, global reservation
feasibility with account switching, deterministic settlement booking,
cancellation cutoff semantics, restart recovery) and the real HTTP surface
served by ``build_handler``.
"""

from __future__ import annotations

import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

from park_sound.demo import minute_records, wait_final, wait_until
from park_sound.model import ProtocolError, build_final_announcement
from park_sound.protocol import ApiError, get_json, post_json, request_json, wait_for_health
from park_sound.server import ServerRuntime, build_handler
from park_sound.store import append_jsonl


def build_runtime(root: Path) -> ServerRuntime:
    return ServerRuntime(
        root / "server",
        initial_coverage=("A", "B"),
        initial_minute=0,
        isolation_wait_seconds=0.01,
        tick_seconds=0.01,
        announce_stdout=False,
    )


def publish_calls(rt: ServerRuntime, times: int) -> None:
    with rt.lock:
        for _ in range(times):
            rt._publish_next_locked()


def ingest(rt: ServerRuntime, records: list[dict]) -> None:
    result = rt.ingest_records({"records": records})
    assert result["ok"], result


def plain_minutes(minutes: range | list[int], value: int = 40) -> list[dict]:
    records: list[dict] = []
    for minute in minutes:
        records += minute_records("A", minute, value=value)
        records += minute_records("B", minute, value=value)
    return records


class AccountRegistrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def test_register_idempotent_same_content_and_conflict_on_change(self) -> None:
        view, status = self.rt.register_account({"account_id": "acct-a", "quota": 100})
        self.assertEqual(status, 201)
        self.assertEqual(
            {k: view[k] for k in ("account_id", "quota", "deducted", "available")},
            {"account_id": "acct-a", "quota": 100, "deducted": 0, "available": 100},
        )

        replay, replay_status = self.rt.register_account(
            {"account_id": "acct-a", "quota": 100}
        )
        self.assertEqual(replay_status, 200)
        self.assertEqual(replay["registered_at"], view["registered_at"])

        # Same number, different content -> rejected.
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.register_account({"account_id": "acct-a", "quota": 999})
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "ACCOUNT_CONTENT_CONFLICT")

        # The original object is untouched.
        self.assertEqual(self.rt.get_account("acct-a")["quota"], 100)
        self.assertEqual([a["account_id"] for a in self.rt.list_accounts()["accounts"]], ["acct-a"])

    def test_quota_must_be_non_negative_integer(self) -> None:
        for bad in (-1, 1.5, True, "100", None):
            with self.subTest(bad=bad):
                with self.assertRaises(ProtocolError):
                    self.rt.register_account({"account_id": f"bad-{type(bad).__name__}", "quota": bad})

    def test_unknown_account_detail_is_404(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.get_account("ghost")
        self.assertEqual(ctx.exception.status, 404)


class PermitApplicationRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        self.rt.register_account({"account_id": "a", "quota": 1000})
        self.rt.register_account({"account_id": "b", "quota": 1000})
        # Publish minute 0 so the last-announced clock is 0.
        ingest(self.rt, plain_minutes([0]))
        publish_calls(self.rt, 1)

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def apply(self, **overrides):
        payload = {
            "permit_id": "P1",
            "start_minute": 2,
            "end_minute": 4,
            "threshold_db": 60,
            "account_ids": ["b", "a"],
        }
        payload.update(overrides)
        return self.rt.apply_permit(payload)

    def test_apply_canonicalizes_and_is_idempotent(self) -> None:
        view, status = self.apply()
        self.assertEqual(status, 201)
        self.assertEqual(view["account_ids"], ["a", "b"])  # sorted canonical
        self.assertEqual(view["status"], "approved")
        self.assertEqual(view["summary"]["pending_minutes"], 2)
        self.assertEqual([m["minute"] for m in view["pending_minutes"]], [2, 3])

        replay, replay_status = self.apply(account_ids=["a", "b"])
        self.assertEqual(replay_status, 200)
        self.assertEqual(replay["created_at"], view["created_at"])
        self.assertEqual(replay["cancel"], None)

        with self.assertRaises(ProtocolError) as ctx:
            self.apply(threshold_db=61)
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "PERMIT_CONTENT_CONFLICT")

    def test_start_must_be_after_logical_and_last_announced_minute(self) -> None:
        # C=0 and L=0: start 0 is not strictly later.
        with self.assertRaises(ProtocolError) as ctx:
            self.apply(permit_id="early", start_minute=0, end_minute=1)
        self.assertEqual(ctx.exception.status, 409)

        # Advance the logical clock ahead of announcements: C=5, L=0.
        self.rt.advance_clock({"minute": 5})
        with self.assertRaises(ProtocolError) as ctx:
            self.apply(permit_id="clock-blocked", start_minute=5, end_minute=6)
        self.assertEqual(ctx.exception.code, "START_NOT_FUTURE")
        view, status = self.apply(permit_id="clock-ok", start_minute=6, end_minute=7)
        self.assertEqual(status, 201)

    def test_last_announced_gate_when_announcements_run_ahead(self) -> None:
        # Fresh runtime state in this test: publish through minute 3, clock stays 0.
        ingest(self.rt, plain_minutes([1, 2, 3]))
        publish_calls(self.rt, 3)  # cursor was 1 after minute 0 -> publish 1,2,3
        self.assertEqual(self.rt.last_announced_minute_locked(), 3)
        with self.assertRaises(ProtocolError) as ctx:
            self.apply(permit_id="ann-blocked", start_minute=3, end_minute=4)
        self.assertEqual(ctx.exception.code, "START_BEFORE_LAST_ANNOUNCED")
        view, status = self.apply(permit_id="ann-ok", start_minute=4, end_minute=5)
        self.assertEqual(status, 201)

    def test_unknown_account_and_malformed_payload_rejected(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.apply(permit_id="bad-acct", account_ids=["ghost"])
        self.assertEqual(ctx.exception.status, 400)
        self.assertEqual(ctx.exception.code, "UNKNOWN_ACCOUNT")
        with self.assertRaises(ProtocolError):
            self.apply(permit_id="bad-interval", start_minute=4, end_minute=4)
        with self.assertRaises(ProtocolError):
            self.rt.apply_permit({"not": "an application"})

    def test_overlapping_permits_rejected_adjacent_allowed(self) -> None:
        first, status = self.apply(permit_id="PA", start_minute=2, end_minute=5)
        self.assertEqual(status, 201)
        # Overlap at minute 4 with the half-open interval.
        with self.assertRaises(ProtocolError) as ctx:
            self.apply(permit_id="PB", start_minute=4, end_minute=6, account_ids=["a"])
        self.assertEqual(ctx.exception.code, "PERMIT_OVERLAP")
        # Touching boundaries [2,5) and [5,6) do not overlap.
        adjacent, status2 = self.apply(
            permit_id="PC", start_minute=5, end_minute=6, account_ids=["a"]
        )
        self.assertEqual(status2, 201)
        # And a preceding adjacent interval.
        before, status3 = self.apply(
            permit_id="PD", start_minute=1, end_minute=2, account_ids=["b"]
        )
        self.assertEqual(status3, 201)
        # PA [2,5), PC [5,6), PD [1,2); PB overlapped and was rejected.
        self.assertEqual(len(self.rt.list_permits()["permits"]), 3)


class GlobalCapacityAndBookingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def test_existing_reservations_can_switch_accounts_for_new_approval(self) -> None:
        # a has exactly 60; b has 100.  P2 is restricted to a and reserves
        # its single minute (60).  P1 may use a or b: a naive frozen plan that
        # parked P1 on a would reject P1; the global re-solve moves P1 to b.
        self.rt.register_account({"account_id": "a", "quota": 60})
        self.rt.register_account({"account_id": "b", "quota": 100})
        ingest(self.rt, plain_minutes([0]))
        publish_calls(self.rt, 1)

        p2, status_p2 = self.rt.apply_permit(
            {"permit_id": "P2", "start_minute": 3, "end_minute": 4,
             "threshold_db": 60, "account_ids": ["a"]}
        )
        self.assertEqual(status_p2, 201)
        p1, status_p1 = self.rt.apply_permit(
            {"permit_id": "P1", "start_minute": 1, "end_minute": 2,
             "threshold_db": 60, "account_ids": ["a", "b"]}
        )
        self.assertEqual(status_p1, 201)

        # Minute 1 (P1): exactly one chargeable second (sec 5 = 70 >= 60).
        m1 = minute_records("A", 1, value=10, overrides={5: 70})
        m1 += minute_records("B", 1, value=10, overrides={5: 70})
        ingest(self.rt, m1)
        publish_calls(self.rt, 1)

        p1_view = self.rt.get_permit("P1")
        self.assertEqual(p1_view["status"], "completed")
        charge = p1_view["settled_minutes"][0]["charges"][0]
        # Lex-first a would leave P2's 60-reservation unfunded; the rule
        # therefore books P1's charge to b.
        self.assertEqual(charge["account_id"], "b")
        self.assertEqual(self.rt.get_account("a")["deducted"], 0)
        self.assertEqual(self.rt.get_account("b")["deducted"], 1)

        # Bridge minute 2 plus P2's minute 3 with all 60 seconds at 80.
        ingest(self.rt, plain_minutes([2], value=5))
        m3 = minute_records("A", 3, value=80) + minute_records("B", 3, value=80)
        ingest(self.rt, m3)
        publish_calls(self.rt, 2)

        p2_view = self.rt.get_permit("P2")
        self.assertEqual(p2_view["status"], "completed")
        self.assertEqual(
            p2_view["settled_minutes"][0]["deductions_by_account"], {"a": 60}
        )
        self.assertEqual(self.rt.get_account("a")["deducted"], 60)
        self.assertEqual(self.rt.get_account("b")["deducted"], 1)
        ledger = self.rt.state["charge_ledger"]
        self.assertEqual(len(ledger), 61)
        self.assertEqual(len({row["charge_id"] for row in ledger}), 61)

    def test_insufficient_global_capacity_rejected(self) -> None:
        self.rt.register_account({"account_id": "a", "quota": 100})
        ingest(self.rt, plain_minutes([0]))
        publish_calls(self.rt, 1)
        # Two minutes need 120 reserved but only 100 exists.
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.apply_permit(
                {"permit_id": "BIG", "start_minute": 2, "end_minute": 4,
                 "threshold_db": 60, "account_ids": ["a"]}
            )
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "INSUFFICIENT_RESERVATION")
        self.assertNotIn("BIG", self.rt.state["permits"])

    def test_threshold_boundary_lex_spill_and_cross_minute_reservation(self) -> None:
        # Total quota exactly matches the 2-minute reservation demand (120),
        # though only 71 units are actually charged.
        self.rt.register_account({"account_id": "a", "quota": 10})
        self.rt.register_account({"account_id": "b", "quota": 110})
        ingest(self.rt, plain_minutes([0]))
        publish_calls(self.rt, 1)
        self.rt.apply_permit(
            {"permit_id": "LEX", "start_minute": 2, "end_minute": 4,
             "threshold_db": 60, "account_ids": ["a", "b"]}
        )

        overrides = {second: 70 for second in range(10)}
        overrides[10] = 60   # exactly at threshold -> charges
        overrides[11] = 59   # below threshold -> does not charge
        m2 = minute_records("A", 2, value=30, overrides=overrides)
        m2 += minute_records("B", 2, value=30, overrides=overrides)
        m1 = plain_minutes([1], value=10)
        m3 = minute_records("A", 3, value=80) + minute_records("B", 3, value=80)
        ingest(self.rt, m1 + m2 + m3)
        publish_calls(self.rt, 3)  # minutes 1, 2, 3

        view = self.rt.get_permit("LEX")
        settled = {item["minute"]: item for item in view["settled_minutes"]}
        self.assertEqual(sorted(settled), [2, 3])

        m2_view = settled[2]
        self.assertEqual(m2_view["charge_count"], 11)
        self.assertEqual(m2_view["deductions_by_account"], {"a": 10, "b": 1})
        self.assertEqual(
            [(row["second"], row["account_id"]) for row in m2_view["charges"]],
            [(second, "a") for second in range(10)] + [(10, "b")],
        )
        # Second 11 (db 59) was never booked.
        self.assertFalse(
            any(row["minute"] == 2 and row["second"] == 11 for row in self.rt.state["charge_ledger"])
        )

        m3_view = settled[3]
        self.assertEqual(m3_view["charge_count"], 60)
        self.assertEqual(m3_view["deductions_by_account"], {"b": 60})

        self.assertEqual(
            view["summary"]["deductions_by_account"], {"a": 10, "b": 61}
        )
        self.assertEqual(self.rt.get_account("a")["deducted"], 10)
        self.assertEqual(self.rt.get_account("b")["deducted"], 61)
        self.assertEqual(self.rt.get_account("b")["available"], 49)


class CancellationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        self.rt.register_account({"account_id": "a", "quota": 300})

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def test_cancel_cutoff_from_clock_when_clock_ahead(self) -> None:
        ingest(self.rt, plain_minutes([0]))
        publish_calls(self.rt, 1)  # L=0, C=0
        self.rt.apply_permit(
            {"permit_id": "CAN", "start_minute": 2, "end_minute": 6,
             "threshold_db": 0, "account_ids": ["a"]}
        )
        self.rt.advance_clock({"minute": 4})  # C=4 > L=0 -> K=4 -> effective 5

        view = self.rt.cancel_permit("CAN", {"reason": "event called off"})
        cancel = view["cancel"]
        self.assertEqual(cancel["current_minute"], 4)
        self.assertEqual(cancel["last_announced_minute"], 0)
        self.assertEqual(cancel["effective_minute"], 5)
        self.assertEqual(view["released_minutes"], [5])
        self.assertEqual([m["minute"] for m in view["pending_minutes"]], [2, 3, 4])
        self.assertEqual(view["status"], "cancelled")

        # Repeated cancellation freezes the original cutoff and interval.
        again = self.rt.cancel_permit("CAN")
        self.assertEqual(again["cancel"]["effective_minute"], 5)
        self.assertEqual(again["released_minutes"], [5])
        self.assertEqual(again["cancel"]["cancelled_at"], cancel["cancelled_at"])

        # Bridge + retained minutes 2..4 settle; released minute 5 must not.
        records = plain_minutes([1], value=10)
        for minute in (2, 3, 4, 5):
            records += minute_records("A", minute, value=80)
            records += minute_records("B", minute, value=80)
        ingest(self.rt, records)
        publish_calls(self.rt, 5)  # cursor 1 -> publish 1..5

        final_view = self.rt.get_permit("CAN")
        settled = {item["minute"]: item for item in final_view["settled_minutes"]}
        self.assertEqual(sorted(settled), [2, 3, 4])
        for minute in (2, 3, 4):
            self.assertEqual(settled[minute]["deductions_by_account"], {"a": 60})
        self.assertEqual(final_view["released_minutes"], [5])
        self.assertEqual(self.rt.get_account("a")["deducted"], 180)
        self.assertEqual(len(self.rt.state["charge_ledger"]), 180)
        self.assertFalse(any(row["minute"] == 5 for row in self.rt.state["charge_ledger"]))

    def test_cancel_cutoff_uses_last_announced_when_ahead(self) -> None:
        # Announcements through minute 3 while the logical clock is still 0.
        ingest(self.rt, plain_minutes([0, 1, 2, 3]))
        publish_calls(self.rt, 4)
        self.assertEqual(self.rt.last_announced_minute_locked(), 3)

        self.rt.apply_permit(
            {"permit_id": "FUT", "start_minute": 4, "end_minute": 7,
             "threshold_db": 0, "account_ids": ["a"]}
        )
        view = self.rt.cancel_permit("FUT")
        # K = max(C=0, L=3) = 3 -> effective minute 4 releases the whole span.
        self.assertEqual(view["cancel"]["effective_minute"], 4)
        self.assertEqual(view["released_minutes"], [4, 5, 6])
        self.assertEqual(view["pending_minutes"], [])

        # A later announcement for a released minute is ignored for billing.
        ingest(self.rt, plain_minutes([4], value=80))
        publish_calls(self.rt, 1)
        self.assertEqual(self.rt.get_account("a")["deducted"], 0)
        self.assertEqual(self.rt.state["charge_ledger"], [])
        self.assertEqual(self.rt.get_permit("FUT")["released_minutes"], [4, 5, 6])

    def test_cancel_unknown_permit_404(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.cancel_permit("nope")
        self.assertEqual(ctx.exception.status, 404)


class RestartRecoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def _runtime(self) -> ServerRuntime:
        return build_runtime(self.root)

    def test_restart_settles_durable_announcement_exactly_once(self) -> None:
        rt = self._runtime()
        try:
            rt.register_account({"account_id": "a", "quota": 100})
            ingest(rt, plain_minutes([0]))
            publish_calls(rt, 1)
            rt.apply_permit(
                {"permit_id": "R1", "start_minute": 1, "end_minute": 2,
                 "threshold_db": 60, "account_ids": ["a"]}
            )
            # Minute 1 is fully collected but its publication/settlement has not
            # run through the runtime hook: simulate the durable announcement
            # boundary (JSONL append) followed by a process restart.
            m1 = minute_records("A", 1, value=80) + minute_records("B", 1, value=80)
            ingest(rt, m1)
            announcement = build_final_announcement(
                1, rt.state["directives"], rt.state["records"], sequence=2
            )
            append_jsonl(rt.final_log, announcement)
            rt.finals[1] = announcement
        finally:
            rt.stop()

        restarted = self._runtime()
        try:
            view = restarted.get_permit("R1")  # read triggers recovery sync
            self.assertEqual(view["settled_minutes"][0]["charge_count"], 60)
            self.assertEqual(
                view["settled_minutes"][0]["deductions_by_account"], {"a": 60}
            )
            self.assertEqual(restarted.get_account("a")["deducted"], 60)
            self.assertEqual(len(restarted.state["charge_ledger"]), 60)
        finally:
            restarted.stop()

        # A second restart replays state and must not double-charge.
        again = self._runtime()
        try:
            self.assertEqual(again.get_account("a")["deducted"], 60)
            self.assertEqual(len(again.state["charge_ledger"]), 60)
            self.assertEqual(again.get_permit("R1")["summary"]["total_deducted"], 60)
        finally:
            again.stop()


class ConcurrencyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        ingest(self.rt, plain_minutes([0]))
        publish_calls(self.rt, 1)

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def test_concurrent_distinct_applications_are_serialized(self) -> None:
        errors: list[BaseException] = []

        def worker(index: int) -> None:
            try:
                aid = f"c{index:02d}"
                self.rt.register_account({"account_id": aid, "quota": 1000})
                start = 10 + 3 * index
                self.rt.apply_permit(
                    {
                        "permit_id": f"Q{index:02d}",
                        "start_minute": start,
                        "end_minute": start + 2,
                        "threshold_db": 50,
                        "account_ids": [aid],
                    }
                )
                self.rt.list_permits()
                self.rt.list_accounts()
                self.rt.health()
            except BaseException as exc:  # noqa: BLE001 - collected for assertion
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)

        self.assertEqual(errors, [])
        views = self.rt.list_permits()["permits"]
        self.assertEqual(len(views), 12)
        for account in self.rt.state["accounts"].values():
            self.assertLessEqual(int(account["deducted"]), int(account["quota"]))
        self.assertEqual(self.rt.state["charge_ledger"], [])


class HttpPermitApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(prefix="park-permit-http-")
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), build_handler(self.rt))
        self.port = int(self.httpd.server_address[1])
        self.server_thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.server_thread.start()
        self.rt.start()
        self.base = f"http://127.0.0.1:{self.port}"
        wait_for_health(self.base, timeout=10)

    def tearDown(self) -> None:
        self.rt.stop()
        self.httpd.shutdown()
        self.server_thread.join(timeout=5)
        self.httpd.server_close()
        self.temp.cleanup()

    def wait_permit(self, permit_id: str, predicate, timeout: float = 12.0):
        deadline = time.monotonic() + timeout
        last: Exception | None = None
        while time.monotonic() < deadline:
            try:
                view = get_json(self.base, f"/v1/permits/{permit_id}", timeout=2)
                if predicate(view):
                    return view
            except ApiError as exc:  # startup/race: retry
                last = exc
            time.sleep(0.05)
        raise AssertionError(f"permit {permit_id} never reached predicate; last={last!r}")

    def test_http_full_flow(self) -> None:
        health = get_json(self.base, "/health")
        self.assertTrue(health["ok"])
        self.assertIn("last_announced_minute", health)

        account = post_json(
            self.base, "/v1/admin/accounts", {"account_id": "alpha", "quota": 60}
        )
        self.assertEqual(account["quota"], 60)
        # Idempotent replay over HTTP.
        replay = request_json(
            "POST", self.base, "/v1/admin/accounts",
            {"account_id": "alpha", "quota": 60},
        )
        self.assertEqual(replay["registered_at"], account["registered_at"])
        with self.assertRaises(ApiError) as ctx:
            post_json(self.base, "/v1/admin/accounts", {"account_id": "alpha", "quota": 1})
        self.assertEqual(ctx.exception.status, 409)

        # Minute 0 final establishes the announcement clock.
        post_json(
            self.base, "/v1/records",
            {"records": minute_records("A", 0, value=40) + minute_records("B", 0, value=40)},
        )
        wait_final(self.base, 0, timeout=10)

        permit = post_json(
            self.base, "/v1/admin/permits",
            {"permit_id": "HTTP-P1", "start_minute": 2, "end_minute": 3,
             "threshold_db": 60, "account_ids": ["alpha"]},
        )
        self.assertEqual(permit["status"], "approved")
        self.assertEqual(permit["summary"]["pending_minutes"], 1)

        replay_permit = post_json(
            self.base, "/v1/admin/permits",
            {"permit_id": "HTTP-P1", "start_minute": 2, "end_minute": 3,
             "threshold_db": 60, "account_ids": ["alpha"]},
        )
        self.assertEqual(replay_permit["created_at"], permit["created_at"])
        with self.assertRaises(ApiError) as ctx:
            post_json(
                self.base, "/v1/admin/permits",
                {"permit_id": "HTTP-P1", "start_minute": 2, "end_minute": 3,
                 "threshold_db": 50, "account_ids": ["alpha"]},
            )
        self.assertEqual(ctx.exception.status, 409)

        with self.assertRaises(ApiError) as ctx:
            get_json(self.base, "/v1/permits/does-not-exist")
        self.assertEqual(ctx.exception.status, 404)

        # Bridge minute 1 and the billed minute 2 (all 60 seconds at 80).
        post_json(
            self.base, "/v1/records",
            {"records": minute_records("A", 1, value=10) + minute_records("B", 1, value=10)},
        )
        post_json(
            self.base, "/v1/records",
            {"records": minute_records("A", 2, value=80) + minute_records("B", 2, value=80)},
        )
        settled = self.wait_permit(
            "HTTP-P1", lambda view: view["summary"]["settled_minutes"] == 1
        )
        self.assertEqual(
            settled["settled_minutes"][0]["deductions_by_account"], {"alpha": 60}
        )
        alpha = get_json(self.base, "/v1/accounts/alpha")
        self.assertEqual(alpha["deducted"], 60)
        self.assertEqual(alpha["available"], 0)
        self.assertEqual(alpha["charge_count"], 60)
        self.assertEqual(alpha["by_permit"][0]["permit_id"], "HTTP-P1")

        # A second permit on another account is cancelled; the cutoff is driven
        # by the last announced minute (now 2) rather than the logical clock (0).
        post_json(self.base, "/v1/admin/accounts", {"account_id": "beta", "quota": 200})
        post_json(
            self.base, "/v1/admin/permits",
            {"permit_id": "HTTP-P2", "start_minute": 4, "end_minute": 6,
             "threshold_db": 1, "account_ids": ["beta"]},
        )
        cancelled = post_json(
            self.base, "/v1/admin/permits/HTTP-P2/cancel", {"reason": "rain"}
        )
        self.assertEqual(cancelled["status"], "cancelled")
        self.assertEqual(cancelled["cancel"]["effective_minute"], 3)
        self.assertEqual(cancelled["released_minutes"], [4, 5])
        again = post_json(
            self.base, "/v1/admin/permits/HTTP-P2/cancel", {"reason": "repeat"}
        )
        self.assertEqual(again["cancel"]["effective_minute"], 3)
        self.assertEqual(again["cancel"]["reason"], "rain")  # original stays

        permits = get_json(self.base, "/v1/permits")
        self.assertEqual([p["permit_id"] for p in permits["permits"]], ["HTTP-P1", "HTTP-P2"])
        accounts = get_json(self.base, "/v1/accounts")
        self.assertEqual([a["account_id"] for a in accounts["accounts"]], ["alpha", "beta"])

    def test_http_concurrent_duplicate_registration_and_distinct_applications(self) -> None:
        errors: list[str] = []

        def register_shared() -> None:
            try:
                request_json(
                    "POST", self.base, "/v1/admin/accounts",
                    {"account_id": "shared", "quota": 500}, timeout=10,
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(f"shared-reg:{exc!r}")

        shared_threads = [threading.Thread(target=register_shared) for _ in range(8)]
        for thread in shared_threads:
            thread.start()
        for thread in shared_threads:
            thread.join(timeout=15)
        self.assertEqual(errors, [])
        self.assertEqual(get_json(self.base, "/v1/accounts/shared")["quota"], 500)

        def apply_one(index: int) -> None:
            try:
                aid = f"h{index}"
                post_json(
                    self.base, "/v1/admin/accounts",
                    {"account_id": aid, "quota": 1000}, timeout=10,
                )
                start = 30 + 2 * index
                post_json(
                    self.base, "/v1/admin/permits",
                    {"permit_id": f"HC{index}", "start_minute": start,
                     "end_minute": start + 2, "threshold_db": 1, "account_ids": [aid]},
                    timeout=10,
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(f"apply-{index}:{exc!r}")

        threads = [threading.Thread(target=apply_one, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)
        self.assertEqual(errors, [])
        self.assertEqual(len(get_json(self.base, "/v1/permits")["permits"]), 8 + 0)
        # The shared account never funds a permit in this test.
        self.assertEqual(get_json(self.base, "/v1/accounts/shared")["deducted"], 0)


if __name__ == "__main__":
    unittest.main()

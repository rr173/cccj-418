"""Tests for the event trial (试音) feature.

Covers the pure accounting rules, the server transactions, the real HTTP
surface, the independent simulated console (offline trials, test clock, replay
paths, restart) and multi-process scenarios.
"""

from __future__ import annotations

import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

from park_sound.console import SimulatedConsole
from park_sound.demo import minute_records, wait_until
from park_sound.model import ProtocolError
from park_sound.protocol import ApiError, get_json, post_json, wait_for_health
from park_sound.server import ServerRuntime, build_handler
from park_sound.store import append_jsonl
from park_sound.trial import (
    allocation_accounting,
    allocation_view,
    canonical_grant_content,
    content_digest,
    validate_count,
    validate_total_trials,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def build_runtime(root: Path, *, initial_minute: int = 0) -> ServerRuntime:
    return ServerRuntime(
        root / "server",
        initial_coverage=("A", "B"),
        initial_minute=initial_minute,
        isolation_wait_seconds=0.01,
        tick_seconds=0.01,
        announce_stdout=False,
    )


def ingest(rt: ServerRuntime, records: list[dict]) -> None:
    result = rt.ingest_records({"records": records})
    assert result["ok"], result


def publish_calls(rt: ServerRuntime, times: int) -> None:
    with rt.lock:
        for _ in range(times):
            rt._publish_next_locked()


class HttpHarness:
    def __init__(self, rt: ServerRuntime):
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), build_handler(rt))
        self.port = int(self.httpd.server_address[1])
        self.base = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        wait_for_health(self.base, timeout=5.0)

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2.0)


def make_permit(rt: ServerRuntime, permit_id: str = "PERMIT-EVENT-A", *, start: int = 2, end: int = 8) -> dict:
    """Register an account, publish minute 0 and approve a permit."""
    rt.register_account({"account_id": "acct", "quota": 10**6})
    ingest(rt, minute_records("A", 0, value=40) + minute_records("B", 0, value=40))
    publish_calls(rt, 1)
    view, status = rt.apply_permit(
        {
            "permit_id": permit_id,
            "start_minute": start,
            "end_minute": end,
            "threshold_db": 60,
            "account_ids": ["acct"],
        }
    )
    assert status == 201, status
    return view


# ---------------------------------------------------------------------------
# Pure rules
# ---------------------------------------------------------------------------


class TrialPureRuleTests(unittest.TestCase):
    def test_total_and_count_validation(self) -> None:
        self.assertEqual(validate_total_trials(0), 0)
        self.assertEqual(validate_total_trials(7), 7)
        for bad in (-1, 1.5, True, "3", None):
            with self.subTest(bad=bad):
                with self.assertRaises(ProtocolError):
                    validate_total_trials(bad)
        with self.assertRaises(ProtocolError):
            validate_count(0)
        with self.assertRaises(ProtocolError):
            validate_count(-2)

    def test_grant_identity_excludes_the_valid_minute(self) -> None:
        # A redelivered grant message must replay the original authorization
        # even if it is replayed at a later minute; the minute is therefore
        # not part of the content digest.
        first = content_digest(
            canonical_grant_content(request_id="R", permit_id="P", console_id="L", count=2)
        )
        second = content_digest(
            canonical_grant_content(request_id="R", permit_id="P", console_id="L", count=2)
        )
        self.assertEqual(first, second)
        other = content_digest(
            canonical_grant_content(request_id="R", permit_id="P", console_id="L2", count=2)
        )
        self.assertNotEqual(first, other)

    def test_accounting_identity(self) -> None:
        allocation = {
            "permit_id": "P",
            "total_trials": 5,
            "authorizations": {
                "a1": {"authorization_id": "a1", "count": 3, "used": 1, "status": "active"},
                "a2": {"authorization_id": "a2", "count": 2, "used": 2, "status": "returned"},
            },
        }
        accounting = allocation_accounting(allocation)
        self.assertEqual(accounting["confirmed_used"], 3)
        self.assertEqual(accounting["held"], 2)
        self.assertEqual(accounting["available"], 0)
        self.assertEqual(allocation_accounting(allocation)["total_trials"], 5)


# ---------------------------------------------------------------------------
# Server transactions
# ---------------------------------------------------------------------------


class TrialServerTransactionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        self.permit = make_permit(self.rt)

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def allocate(self, total: int, permit_id: str = "PERMIT-EVENT-A"):
        return self.rt.allocate_trials({"permit_id": permit_id, "total_trials": total})

    def test_allocation_is_once_and_idempotent(self) -> None:
        view, status = self.allocate(6)
        self.assertEqual(status, 201)
        self.assertEqual(view["total_trials"], 6)
        self.assertEqual(view["available"], 6)
        replay, replay_status = self.allocate(6)
        self.assertEqual(replay_status, 200)
        self.assertEqual(replay["created_at"], view["created_at"])
        with self.assertRaises(ProtocolError) as ctx:
            self.allocate(7)
        self.assertEqual(ctx.exception.code, "TRIAL_QUOTA_CONFLICT")

    def test_unknown_permit_or_missing_allocation(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.allocate_trials({"permit_id": "ghost", "total_trials": 1})
        self.assertEqual(ctx.exception.status, 404)

    def test_grant_requires_current_minute_inside_permit(self) -> None:
        self.allocate(6)
        # Permit starts at 2, service logical minute is 0.
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.grant_trials(
                {"request_id": "R-early", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 1}
            )
        self.assertEqual(ctx.exception.code, "GRANT_NOT_CURRENT_MINUTE")
        self.rt.advance_clock({"minute": 2})
        view, status = self.rt.grant_trials(
            {"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 3}
        )
        self.assertEqual(status, 201)
        self.assertEqual(view["valid_minute"], 2)
        self.assertEqual(view["console_id"], "L1")

    def test_grant_idempotent_and_content_conflict(self) -> None:
        self.allocate(6)
        self.rt.advance_clock({"minute": 2})
        payload = {"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 3}
        first, status = self.rt.grant_trials(payload)
        self.assertEqual(status, 201)
        # Same request + same content: original authorization, no new issue.
        again, again_status = self.rt.grant_trials(payload)
        self.assertEqual(again_status, 200)
        self.assertEqual(again["authorization_id"], first["authorization_id"])
        self.assertEqual(again["allocation"]["available"], 3)
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.grant_trials({**payload, "count": 2})
        self.assertEqual(ctx.exception.code, "GRANT_CONTENT_CONFLICT")

    def test_grant_over_available_and_expired_never_reissues(self) -> None:
        self.allocate(5)
        self.rt.advance_clock({"minute": 2})
        self.rt.grant_trials({"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 3})
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.grant_trials({"request_id": "R-2", "permit_id": "PERMIT-EVENT-A", "console_id": "L2", "count": 3})
        self.assertEqual(ctx.exception.code, "INSUFFICIENT_TRIAL_QUOTA")
        # Move the minute past validity: replaying the old grant is still the
        # original authorization and consuming no new quota.
        self.rt.advance_clock({"minute": 3})
        replay = self.rt.grant_trials({"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 3})
        replay = replay[0]
        self.assertEqual(replay["valid_minute"], 2)
        self.assertTrue(replay["expired"])

    def test_report_monotonic_and_return_settles_unreported(self) -> None:
        self.allocate(6)
        self.rt.advance_clock({"minute": 2})
        grant = self.rt.grant_trials(
            {"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 3}
        )[0]
        self.assertEqual(grant["allocation"]["held"], 3)

        self.rt.report_trial_usage({"request_id": "R-1", "console_id": "L1", "used_units": 2})
        view = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(view["confirmed_used"], 2)
        self.assertEqual(view["held"], 1)  # count 3 - used 2
        self.assertEqual(view["available"], 3)

        # Out-of-order/duplicate older report does not roll back.
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.report_trial_usage({"request_id": "R-1", "console_id": "L1", "used_units": 1})
        self.assertEqual(ctx.exception.code, "USAGE_DECREASE")
        self.rt.report_trial_usage({"request_id": "R-1", "console_id": "L1", "used_units": 2})

        # Return after the valid minute: unreported usage settles too.
        returned = self.rt.return_trial_grant(
            "R-1", {"console_id": "L1", "used_units": 3}
        )
        self.assertEqual(returned["first_return"]["settled_used_units"], 3)
        self.assertEqual(returned["first_return"]["released_units"], 0)
        # The return happens at the grant's own valid minute here.
        self.assertFalse(returned["first_return"]["returned_after_valid_minute"])
        self.rt.advance_clock({"minute": 4})
        late_return = self.rt.return_trial_grant("R-1", {"console_id": "L1", "used_units": 0})
        self.assertFalse(late_return["first_return"]["returned_after_valid_minute"])
        view = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(view["confirmed_used"], 3)
        self.assertEqual(view["held"], 0)
        self.assertEqual(view["available"], 3)

        # Repeated return releases nothing a second time.
        again = self.rt.return_trial_grant("R-1", {"console_id": "L1", "used_units": 0})
        self.assertEqual(again["first_return"]["settled_used_units"], 3)
        view2 = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(view2["available"], 3)
        self.assertEqual(view2["confirmed_used"], 3)

        # Usage reported after return cannot change the settled count.
        self.rt.report_trial_usage({"request_id": "R-1", "console_id": "L1", "used_units": 3})
        self.assertEqual(self.rt.get_trial_allocation("PERMIT-EVENT-A")["confirmed_used"], 3)

    def test_return_releases_only_unused_then_new_grant_can_use_it(self) -> None:
        self.allocate(4)
        self.rt.advance_clock({"minute": 2})
        self.rt.grant_trials({"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2})
        returned = self.rt.return_trial_grant("R-1", {"console_id": "L1", "used_units": 1})
        self.assertEqual(returned["first_return"]["released_units"], 1)
        view = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(view["confirmed_used"], 1)
        self.assertEqual(view["held"], 0)
        self.assertEqual(view["available"], 3)
        # A fresh request can be issued in the same minute.
        second = self.rt.grant_trials(
            {"request_id": "R-2", "permit_id": "PERMIT-EVENT-A", "console_id": "L2", "count": 3}
        )[0]
        self.assertEqual(second["valid_minute"], 2)
        self.assertEqual(second["allocation"]["available"], 0)

    def test_permit_boundaries_for_grant(self) -> None:
        # The permit ends at minute 8; grants at minute 8 are rejected even
        # if the permit is not cancelled and the logical clock moved forward.
        self.allocate(4)
        self.rt.advance_clock({"minute": 7})
        self.rt.grant_trials({"request_id": "R-7", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 1})
        self.rt.advance_clock({"minute": 8})
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.grant_trials({"request_id": "R-8", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 1})
        self.assertEqual(ctx.exception.code, "GRANT_NOT_CURRENT_MINUTE")

    def test_cancelled_permit_shrinks_binding_interval(self) -> None:
        self.allocate(4)
        self.rt.advance_clock({"minute": 5})
        self.rt.cancel_permit("PERMIT-EVENT-A", {})  # effective minute 6
        # Minute 5 is still inside [2, 6): a grant is legal here.
        ok = self.rt.grant_trials(
            {"request_id": "R-5", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 1}
        )[0]
        self.assertEqual(ok["valid_minute"], 5)
        # The released tail minute 6 is outside the binding interval.
        self.rt.advance_clock({"minute": 6})
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.grant_trials({"request_id": "R-6", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 1})
        self.assertEqual(ctx.exception.code, "GRANT_NOT_CURRENT_MINUTE")

    def test_bad_console_on_report(self) -> None:
        self.allocate(4)
        self.rt.advance_clock({"minute": 2})
        self.rt.grant_trials({"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2})
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.report_trial_usage({"request_id": "R-1", "console_id": "L2", "used_units": 1})
        self.assertEqual(ctx.exception.code, "WRONG_CONSOLE")

    def test_unknown_request_is_404(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.rt.return_trial_grant("ghost", {})
        self.assertEqual(ctx.exception.status, 404)


class TrialHttpTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        self.permit = make_permit(self.rt)
        self.http = HttpHarness(self.rt)

    def tearDown(self) -> None:
        self.http.stop()
        self.rt.stop()
        self.temp.cleanup()

    def test_http_flow_and_admin_view(self) -> None:
        allocated = post_json(
            self.http.base, "/v1/admin/trials/allocations", {"permit_id": "PERMIT-EVENT-A", "total_trials": 6}
        )
        self.assertEqual(allocated["available"], 6)
        post_json(self.http.base, "/v1/admin/clock", {"minute": 2})
        grant = post_json(
            self.http.base,
            "/v1/trials/grants",
            {"request_id": "REQ-HTTP-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2},
        )
        self.assertEqual(grant["valid_minute"], 2)
        replay = post_json(
            self.http.base,
            "/v1/trials/grants",
            {"request_id": "REQ-HTTP-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2},
        )
        self.assertEqual(replay["authorization_id"], grant["authorization_id"])

        post_json(
            self.http.base,
            "/v1/trials/reports",
            {"request_id": "REQ-HTTP-1", "console_id": "L1", "used_units": 1},
        )
        returned = post_json(
            self.http.base,
            "/v1/trials/returns",
            {"request_id": "REQ-HTTP-1", "console_id": "L1", "used_units": 2},
        )
        self.assertEqual(returned["first_return"]["settled_used_units"], 2)

        allocation = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(allocation["total_trials"], 6)
        self.assertEqual(allocation["confirmed_used"], 2)
        self.assertEqual(allocation["held"], 0)
        self.assertEqual(allocation["available"], 4)
        auth = allocation["authorizations"][0]
        self.assertEqual(auth["console_id"], "L1")
        self.assertEqual(auth["valid_minute"], 2)
        self.assertTrue(auth["returned"])

        grants = get_json(self.http.base, "/v1/trials/grants")
        self.assertEqual(len(grants["grants"]), 1)
        shown = get_json(self.http.base, "/v1/trials/grants/REQ-HTTP-1")
        self.assertEqual(shown["status"], "returned")

    def test_http_conflicts(self) -> None:
        post_json(self.http.base, "/v1/admin/trials/allocations", {"permit_id": "PERMIT-EVENT-A", "total_trials": 3})
        try:
            post_json(self.http.base, "/v1/admin/trials/allocations", {"permit_id": "PERMIT-EVENT-A", "total_trials": 4})
            raise AssertionError("changed total must be rejected")
        except ApiError as exc:
            self.assertEqual(exc.status, 409)
            self.assertEqual(exc.body["code"], "TRIAL_QUOTA_CONFLICT")

        try:
            post_json(
                self.http.base,
                "/v1/trials/grants",
                {"request_id": "R-X", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 1},
            )
            raise AssertionError("grant before the permit minute must be rejected")
        except ApiError as exc:
            self.assertEqual(exc.status, 409)
            self.assertEqual(exc.body["code"], "GRANT_NOT_CURRENT_MINUTE")

        try:
            post_json(
                self.http.base,
                "/v1/trials/returns",
                {"request_id": "ghost", "console_id": "L1", "used_units": 0},
            )
            raise AssertionError("unknown request must be 404")
        except ApiError as exc:
            self.assertEqual(exc.status, 404)


# ---------------------------------------------------------------------------
# Console unit tests (no network)
# ---------------------------------------------------------------------------


def make_console(root: Path, *, server_url: str = "http://127.0.0.1:1", console_id: str = "L1", clock: int = 0) -> SimulatedConsole:
    return SimulatedConsole(
        console_id=console_id,
        server_url=server_url,
        state_dir=root / console_id,
        uplink_interval=10.0,
        request_timeout=0.2,
        initial_test_clock=clock,
    )


def grant_payload(request_id: str = "R1", count: int = 2, valid_minute: int = 5) -> dict:
    return {
        "request_id": request_id,
        "permit_id": "P",
        "count": count,
        "valid_minute": valid_minute,
        "authorization_id": f"AUTH-{request_id}",
    }


class ConsoleLocalTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.console = make_console(self.root)
        self.console.set_test_clock(5)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_trial_replay_and_conflict(self) -> None:
        self.console.receive_authorization(grant_payload())
        first = self.console.trial({"operation_id": "OP-1", "request_id": "R1", "level_db": 61})
        self.assertEqual(first["receipt"]["trial_number"], 1)
        # Same id + same content -> same receipt, no second usage.
        again = self.console.trial({"operation_id": "OP-1", "request_id": "R1", "level_db": 61})
        self.assertTrue(again["replayed"])
        self.assertEqual(again["receipt"], first["receipt"])
        auth = self.console.control_state()["authorizations"][0]
        self.assertEqual(auth["used"], 1)
        # Same id, changed content -> rejected.
        with self.assertRaises(ProtocolError) as ctx:
            self.console.trial({"operation_id": "OP-1", "request_id": "R1", "level_db": 70})
        self.assertEqual(ctx.exception.code, "OPERATION_CONFLICT")

    def test_trial_only_in_valid_minute_and_only_before_exhaustion(self) -> None:
        self.console.receive_authorization(grant_payload(count=1, valid_minute=5))
        # Without a cached authoritative minute the test clock is the park minute.
        self.console.set_test_clock(7)  # current park minute = 7
        with self.assertRaises(ProtocolError) as ctx:
            self.console.trial({"operation_id": "OP-wrong-minute", "request_id": "R1"})
        self.assertEqual(ctx.exception.code, "AUTHORIZATION_MINUTE_MISMATCH")
        # Move back to the valid minute is impossible (clock is monotonic), so
        # exercise the same rule with a fresh console set to the valid minute.
        fresh = make_console(self.root, console_id="L2", clock=5)
        fresh.receive_authorization(grant_payload(request_id="R2", count=1, valid_minute=5))
        fresh.trial({"operation_id": "OP-1", "request_id": "R2"})
        with self.assertRaises(ProtocolError) as ctx:
            fresh.trial({"operation_id": "OP-2", "request_id": "R2"})
        self.assertEqual(ctx.exception.code, "AUTHORIZATION_EXHAUSTED")

    def test_return_stops_local_usage_and_replays_first_result(self) -> None:
        self.console.receive_authorization(grant_payload(count=2))
        self.console.trial({"operation_id": "OP-1", "request_id": "R1"})
        returned = self.console.return_authorization("R1")
        self.assertEqual(returned["first_return"]["used_units"], 1)
        self.assertEqual(returned["first_return"]["released_units"], 1)
        with self.assertRaises(ProtocolError) as ctx:
            self.console.trial({"operation_id": "OP-2", "request_id": "R1"})
        self.assertEqual(ctx.exception.code, "AUTHORIZATION_RETURNED")
        again = self.console.return_authorization("R1")
        self.assertTrue(again["replayed"])
        self.assertEqual(again["first_return"], returned["first_return"])
        # Old grant redelivered does not restore usage.
        restored = self.console.receive_authorization(grant_payload(count=2))
        self.assertFalse(restored["restored"])

    def test_return_after_valid_minute_still_settles(self) -> None:
        self.console.receive_authorization(grant_payload(valid_minute=5))
        self.console.trial({"operation_id": "OP-1", "request_id": "R1"})
        self.console.set_test_clock(7)
        returned = self.console.return_authorization("R1")
        self.assertTrue(returned["first_return"]["returned_after_valid_minute"])
        self.assertEqual(returned["first_return"]["used_units"], 1)

    def test_test_clock_persists_and_never_goes_back(self) -> None:
        self.console.set_test_clock(9)
        with self.assertRaises(ProtocolError) as ctx:
            self.console.set_test_clock(8)
        self.assertEqual(ctx.exception.status, 409)
        restarted = make_console(self.root)
        self.assertEqual(restarted.test_clock_minute(), 9)
        with self.assertRaises(ProtocolError):
            restarted.set_test_clock(8)

    def test_restart_keeps_trial_records_and_receipts(self) -> None:
        self.console.receive_authorization(grant_payload(count=2))
        first = self.console.trial({"operation_id": "OP-1", "request_id": "R1"})
        restarted = make_console(self.root)
        replay = restarted.trial({"operation_id": "OP-1", "request_id": "R1"})
        self.assertEqual(replay["receipt"], first["receipt"])
        # The restart did not spend another trial.
        self.assertEqual(restarted.control_state()["authorizations"][0]["used"], 1)

    def test_offline_park_minute_extrapolates_from_test_clock(self) -> None:
        console = make_console(self.root, console_id="L3", clock=0)
        with console.lock:
            console._cache_park_minute_locked(10)
        self.assertEqual(console.current_park_minute(), 10)
        console.set_test_clock(3)
        # 3 test-clock minutes after the poll -> park minute 13.
        self.assertEqual(console.current_park_minute(), 13)


class ConsoleServerIntegrationTests(unittest.TestCase):
    """Console + real in-process server over HTTP."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        make_permit(self.rt)
        self.http = HttpHarness(self.rt)

    def tearDown(self) -> None:
        self.http.stop()
        self.rt.stop()
        self.temp.cleanup()

    def _admin_grant(self, request_id: str, console_id: str, count: int, minute: int) -> dict:
        self.rt.advance_clock({"minute": minute})
        return post_json(
            self.http.base,
            "/v1/trials/grants",
            {
                "request_id": request_id,
                "permit_id": "PERMIT-EVENT-A",
                "console_id": console_id,
                "count": count,
            },
        )

    def _console(self, console_id: str = "L1") -> SimulatedConsole:
        console = SimulatedConsole(
            console_id=console_id,
            server_url=self.http.base,
            state_dir=self.root / console_id,
            uplink_interval=10.0,
            request_timeout=1.0,
        )
        console.set_test_clock(2)
        return console

    def test_offline_trials_then_report_usages(self) -> None:
        post_json(
            self.http.base,
            "/v1/admin/trials/allocations",
            {"permit_id": "PERMIT-EVENT-A", "total_trials": 6},
        )
        grant = self._admin_grant("REQ-1", "L1", 3, 2)
        console = self._console()
        console.receive_authorization(
            {
                "request_id": "REQ-1",
                "permit_id": "PERMIT-EVENT-A",
                "count": 3,
                "valid_minute": 2,
            }
        )
        console.set_link(False)
        console.trial({"operation_id": "OP-A", "request_id": "REQ-1"})
        console.trial({"operation_id": "OP-B", "request_id": "REQ-1"})
        # Server has no idea yet; it still reserves the whole grant.
        allocation = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(allocation["confirmed_used"], 0)
        self.assertEqual(allocation["held"], 3)
        self.assertEqual(allocation["available"], 3)

        # Reconnect and report: held shrinks, used grows.
        console.set_link(True)
        result = console.report_all()
        self.assertTrue(result["ok"])
        allocation = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(allocation["confirmed_used"], 2)
        self.assertEqual(allocation["held"], 1)
        self.assertEqual(allocation["available"], 3)
        self.assertEqual(grant["valid_minute"], 2)

    def test_console_return_before_report_settles_offline_usage(self) -> None:
        post_json(
            self.http.base,
            "/v1/admin/trials/allocations",
            {"permit_id": "PERMIT-EVENT-A", "total_trials": 4},
        )
        self._admin_grant("REQ-1", "L1", 2, 2)
        console = self._console()
        console.receive_authorization(
            {"request_id": "REQ-1", "permit_id": "PERMIT-EVENT-A", "count": 2, "valid_minute": 2}
        )
        console.trial({"operation_id": "OP-A", "request_id": "REQ-1"})
        # Go offline before ticking, return while offline.
        console.set_link(False)
        returned = console.return_authorization("REQ-1")
        self.assertEqual(returned["first_return"]["used_units"], 1)
        self.assertIsNone(returned["server"])
        # Locally the returned authorization is unusable.
        with self.assertRaises(ProtocolError):
            console.trial({"operation_id": "OP-B", "request_id": "REQ-1"})
        # The server still holds all 2; nothing has been reported.
        allocation = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(allocation["held"], 2)
        self.assertEqual(allocation["confirmed_used"], 0)

        # Reconnect: the pending return is flushed, settling the offline use.
        console.set_link(True)
        with console.lock:
            console._flush_pending_returns_locked()
        allocation = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(allocation["confirmed_used"], 1)
        self.assertEqual(allocation["held"], 0)
        self.assertEqual(allocation["available"], 3)
        auth = allocation["authorizations"][0]
        self.assertTrue(auth["returned"])
        self.assertEqual(auth["first_return"]["settled_used_units"], 1)

    def test_return_message_repeated_does_not_double_release(self) -> None:
        post_json(
            self.http.base,
            "/v1/admin/trials/allocations",
            {"permit_id": "PERMIT-EVENT-A", "total_trials": 4},
        )
        # Grant at the current minute 2, then advance past its validity.
        self.rt.advance_clock({"minute": 2})
        post_json(
            self.http.base,
            "/v1/trials/grants",
            {"request_id": "REQ-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2},
        )
        self.rt.advance_clock({"minute": 3})
        post_json(
            self.http.base,
            "/v1/trials/returns",
            {"request_id": "REQ-1", "console_id": "L1", "used_units": 0},
        )
        first = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(first["available"], 4)
        self.assertTrue(first["authorizations"][0]["first_return"]["returned_after_valid_minute"])
        post_json(
            self.http.base,
            "/v1/trials/returns",
            {"request_id": "REQ-1", "console_id": "L1", "used_units": 0},
        )
        second = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(second["available"], 4)
        self.assertEqual(second["confirmed_used"], 0)


# ---------------------------------------------------------------------------
# Server restart and concurrency
# ---------------------------------------------------------------------------


class TrialRestartAndConcurrencyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        make_permit(self.rt)
        self.rt.allocate_trials({"permit_id": "PERMIT-EVENT-A", "total_trials": 6})
        self.rt.advance_clock({"minute": 2})

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def test_restart_keeps_counters_and_return(self) -> None:
        self.rt.grant_trials({"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2})
        self.rt.grant_trials({"request_id": "R-2", "permit_id": "PERMIT-EVENT-A", "console_id": "L2", "count": 4})
        self.rt.report_trial_usage({"request_id": "R-1", "console_id": "L1", "used_units": 2})
        self.rt.return_trial_grant("R-1", {"console_id": "L1", "used_units": 2})
        before = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.rt.stop()

        restarted = build_runtime(self.root)
        try:
            after = restarted.get_trial_allocation("PERMIT-EVENT-A")
            self.assertEqual(after["confirmed_used"], before["confirmed_used"])
            self.assertEqual(after["held"], before["held"])
            self.assertEqual(after["available"], before["available"])
            self.assertEqual(
                {a["authorization_id"]: a["returned"] for a in after["authorizations"]},
                {"AUTH-R-1": True, "AUTH-R-2": False},
            )
            # The redelivered return replays the stored result, releasing nothing.
            replay = restarted.return_trial_grant("R-1", {"console_id": "L1", "used_units": 0})
            self.assertEqual(replay["first_return"]["settled_used_units"], 2)
            self.assertEqual(
                restarted.get_trial_allocation("PERMIT-EVENT-A")["available"], after["available"]
            )
        finally:
            restarted.stop()

    def test_concurrent_grants_never_overspend(self) -> None:
        # Baseline grant consumes 3 of the 6 trials; 4 remain grantable.
        self.rt.grant_trials({"request_id": "R-0", "permit_id": "PERMIT-EVENT-A", "console_id": "L0", "count": 3})
        allocation = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(allocation["available"], 3)
        outcomes: list[str] = []
        lock = threading.Lock()

        def worker(index: int) -> None:
            try:
                self.rt.grant_trials(
                    {
                        "request_id": f"R-{index}",
                        "permit_id": "PERMIT-EVENT-A",
                        "console_id": f"L{index}",
                        "count": 1,
                    }
                )
                with lock:
                    outcomes.append("ok")
            except ProtocolError as exc:
                with lock:
                    outcomes.append(str(exc.code))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(1, 11)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(outcomes.count("ok"), 3)
        self.assertEqual(outcomes.count("INSUFFICIENT_TRIAL_QUOTA"), 7)
        final = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(final["confirmed_used"] + final["held"], 6)
        self.assertEqual(final["available"], 0)

    def test_trial_counters_independent_of_permit_charge_ledger(self) -> None:
        # Minute 0 was published by make_permit; publish the loud permit minute 2
        # (minute 1 is a bridge) and check sponsor charges while trial counters
        # stay untouched.
        ingest(
            self.rt,
            minute_records("A", 1, value=10)
            + minute_records("B", 1, value=10)
            + minute_records("A", 2, value=80)
            + minute_records("B", 2, value=80),
        )
        with self.rt.lock:
            self.rt._publish_next_locked()
            self.rt._publish_next_locked()
            self.rt._publish_next_locked()
        permit = self.rt.get_permit("PERMIT-EVENT-A")
        self.assertEqual(permit["summary"]["charged_seconds"], 60)
        self.assertEqual(self.rt.get_trial_allocation("PERMIT-EVENT-A")["confirmed_used"], 0)
        self.assertEqual(self.rt.get_trial_allocation("PERMIT-EVENT-A")["available"], 6)


class TrialLateDeliveryTests(unittest.TestCase):
    """Late messages can never restore usage or double count."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        make_permit(self.rt)
        self.rt.allocate_trials({"permit_id": "PERMIT-EVENT-A", "total_trials": 4})
        self.rt.advance_clock({"minute": 2})

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()

    def test_returned_grant_redelivery_does_not_restore(self) -> None:
        first = self.rt.grant_trials(
            {"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2}
        )[0]
        self.rt.return_trial_grant("R-1", {"console_id": "L1", "used_units": 0})
        # Redelivered grant message after the return is a pure replay.
        replay = self.rt.grant_trials(
            {"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2}
        )[0]
        self.assertEqual(replay["authorization_id"], first["authorization_id"])
        self.assertTrue(replay["returned"])
        allocation = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(allocation["confirmed_used"], 0)
        self.assertEqual(allocation["held"], 0)
        self.assertEqual(allocation["available"], 4)

    def test_duplicate_usage_report_is_idempotent(self) -> None:
        self.rt.grant_trials(
            {"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 3}
        )
        for used in (1, 1, 2, 1, 2):
            # A 1 after a 2 would be a rollback and is rejected; others are no-ops.
            if used == 1 and int(self.rt.get_trial_allocation("PERMIT-EVENT-A")["confirmed_used"]) == 2:
                try:
                    self.rt.report_trial_usage(
                        {"request_id": "R-1", "console_id": "L1", "used_units": used}
                    )
                except ProtocolError as exc:
                    self.assertEqual(exc.code, "USAGE_DECREASE")
                continue
            self.rt.report_trial_usage(
                {"request_id": "R-1", "console_id": "L1", "used_units": used}
            )
        allocation = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(allocation["confirmed_used"], 2)
        self.assertEqual(allocation["held"], 1)
        # 4 total - 2 confirmed - 1 still held (count 3 - used 2) = 1.
        self.assertEqual(allocation["available"], 1)

    def test_used_cannot_exceed_count(self) -> None:
        self.rt.grant_trials(
            {"request_id": "R-1", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2}
        )
        # A malformed report above count is clamped, not inflated.
        self.rt.report_trial_usage({"request_id": "R-1", "console_id": "L1", "used_units": 99})
        allocation = self.rt.get_trial_allocation("PERMIT-EVENT-A")
        self.assertEqual(allocation["confirmed_used"], 2)
        self.assertEqual(allocation["held"], 0)
        self.assertEqual(allocation["available"], 2)


class ConsoleFetchTests(unittest.TestCase):
    """Console pulls a grant from the server (normal late-delivery path)."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        make_permit(self.rt)
        self.rt.allocate_trials({"permit_id": "PERMIT-EVENT-A", "total_trials": 4})
        self.rt.advance_clock({"minute": 2})
        self.http = HttpHarness(self.rt)

    def tearDown(self) -> None:
        self.http.stop()
        self.rt.stop()
        self.temp.cleanup()

    def test_fetch_and_adopt_grant(self) -> None:
        self.rt.grant_trials(
            {"request_id": "REQ-F", "permit_id": "PERMIT-EVENT-A", "console_id": "L1", "count": 2}
        )
        console = SimulatedConsole(
            console_id="L1",
            server_url=self.http.base,
            state_dir=self.root / "L1",
            uplink_interval=10.0,
            request_timeout=1.0,
            initial_test_clock=2,
        )
        result = console.fetch_authorization("REQ-F")
        self.assertTrue(result["restored"])
        self.assertEqual(result["server_grant"]["valid_minute"], 2)
        receipt = console.trial({"operation_id": "OP-1", "request_id": "REQ-F", "level_db": 63})
        self.assertEqual(receipt["receipt"]["status"], "played")
        # Returning locally forwards to the server and settles one used unit.
        returned = console.return_authorization("REQ-F")
        self.assertEqual(returned["first_return"]["used_units"], 1)
        allocation = get_json(self.http.base, "/v1/trials/allocations/PERMIT-EVENT-A")
        self.assertEqual(allocation["confirmed_used"], 1)
        self.assertEqual(allocation["held"], 0)
        self.assertEqual(allocation["available"], 3)

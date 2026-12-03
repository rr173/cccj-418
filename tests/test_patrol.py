"""Tests for the patrol inspection HTTP feature.

Covers the full rule set added on top of the immutable final announcements:

* calibration correction rules (latest active sheet, vacancy stays vacant,
  withdrawal, idempotent registration/conflict);
* calibrated per-second max with tied stations, 70 dB alert fragments that
  span minute boundaries and pending segments;
* claim/return counting, changed evidence, lapsed completions, overlapping
  claims, idempotent replay and the first-return-is-frozen rule;
* restart durability of calibration/claim receipts;
* serialization through the real HTTP surface served by ``build_handler``.
"""

from __future__ import annotations

import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

from park_sound.demo import minute_records
from park_sound.model import ProtocolError, make_observation
from park_sound.patrol import (
    ALERT_THRESHOLD_DB,
    PatrolService,
    coalesce,
    derive_second,
    interval_to_range,
    validate_half_open_interval,
)
from park_sound.protocol import ApiError, get_json, post_json, wait_for_health
from park_sound.server import ServerRuntime, build_handler


# ---------------------------------------------------------------------------
# Test fixtures
# ---------------------------------------------------------------------------


def build_runtime(root: Path) -> ServerRuntime:
    return ServerRuntime(
        root / "server",
        initial_coverage=("A", "B"),
        initial_minute=0,
        isolation_wait_seconds=0.01,
        tick_seconds=0.01,
        announce_stdout=False,
    )


def publish(rt: ServerRuntime, times: int) -> None:
    with rt.lock:
        for _ in range(times):
            rt._publish_next_locked()


def ingest(rt: ServerRuntime, records: list[dict]) -> None:
    result = rt.ingest_records({"records": records})
    assert result["ok"], result


def quiet_minute(station: str, minute: int, value: int = 40) -> list[dict]:
    return minute_records(station, minute, value=value)


def minute_with_overrides(
    station: str, minute: int, *, base: int = 40, overrides: dict[int, int] | None = None
) -> list[dict]:
    return minute_records(station, minute, value=base, overrides=overrides or {})


def interval(sm: int, ss: int, em: int, es: int) -> dict[str, int]:
    return {
        "start_minute": sm,
        "start_second": ss,
        "end_minute": em,
        "end_second": es,
    }


class HttpHarness:
    """Real in-process ThreadingHTTPServer bound to an ephemeral port."""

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


# ---------------------------------------------------------------------------
# Pure rule tests
# ---------------------------------------------------------------------------


class PureRuleTests(unittest.TestCase):
    def test_half_open_interval_and_second_addressing(self) -> None:
        iv = validate_half_open_interval(interval(1, 30, 2, 10))
        indices = list(interval_to_range(iv))
        self.assertEqual(indices[0], 90)
        self.assertEqual(indices[-1], 129)
        self.assertEqual(len(indices), 40)
        with self.assertRaises(ProtocolError):
            validate_half_open_interval(interval(2, 0, 2, 0))
        with self.assertRaises(ProtocolError):
            validate_half_open_interval(interval(2, 30, 2, 10))

    def test_coalesce_merges_runs(self) -> None:
        self.assertEqual(coalesce([]), [])
        self.assertEqual(
            coalesce([60, 61, 62, 65, 66, 70]),
            [
                interval(1, 0, 1, 3),
                interval(1, 5, 1, 7),
                interval(1, 10, 1, 11),
            ],
        )

    def test_derive_second_keeps_tied_max_stations_and_vacancies(self) -> None:
        announcement_second = {
            "state": "value",
            "value": 75,
            "reports": [
                {"station": "A", "kind": "value", "db": 75},
                {"station": "B", "kind": "value", "db": 70},
                {"station": "C", "kind": "empty", "db": None},
            ],
        }
        evidence = derive_second(3, 7, announcement_second, {"A": -5, "B": +5})
        self.assertTrue(evidence["has_value"])
        # A: 75-5=70, B: 70+5=75 -> B wins alone.
        self.assertEqual(evidence["value"], 75)
        self.assertEqual(evidence["stations"], ["B"])
        self.assertTrue(evidence["alert"])

        tied = derive_second(
            3,
            7,
            announcement_second,
            {"A": 0, "B": +5},  # A=75, B=75
        )
        self.assertEqual(tied["value"], 75)
        self.assertEqual(tied["stations"], ["A", "B"])

        all_empty = {
            "state": "empty",
            "value": None,
            "reports": [
                {"station": "A", "kind": "empty", "db": None},
                {"station": "B", "kind": "empty", "db": None},
            ],
        }
        empty_evidence = derive_second(3, 8, all_empty, {"A": +10})
        self.assertFalse(empty_evidence["has_value"])
        self.assertIsNone(empty_evidence["value"])
        self.assertEqual(empty_evidence["stations"], [])
        self.assertFalse(empty_evidence["alert"])

    def test_alert_threshold_is_inclusive_70(self) -> None:
        announcement_second = {
            "state": "value",
            "reports": [{"station": "A", "kind": "value", "db": 70}],
        }
        evidence = derive_second(0, 0, announcement_second, {})
        self.assertEqual(evidence["value"], ALERT_THRESHOLD_DB)
        self.assertTrue(evidence["alert"])


# ---------------------------------------------------------------------------
# Service-level transaction tests
# ---------------------------------------------------------------------------


class PatrolServiceFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.rt = build_runtime(self.root)
        # Two fully announced minutes; A is loud at seconds 10..12 of minute 0,
        # B is loud at seconds 58..59 of minute 0 and second 0..1 of minute 1
        # so an alert fragment spans the minute boundary.
        minute0_a = {10: 72, 11: 72, 12: 72, 58: 60, 59: 60}
        minute0_b = {10: 50, 11: 50, 12: 50, 58: 71, 59: 71}
        minute1_a = {0: 60, 1: 60}
        minute1_b = {0: 73, 1: 73}
        ingest(
            self.rt,
            minute_with_overrides("A", 0, overrides=minute0_a)
            + minute_with_overrides("B", 0, overrides=minute0_b)
            + minute_with_overrides("A", 1, overrides=minute1_a)
            + minute_with_overrides("B", 1, overrides=minute1_b),
        )
        publish(self.rt, 2)
        self.patrol: PatrolService = self.rt.patrol

    def tearDown(self) -> None:
        self.rt.stop()
        self.temp.cleanup()


class CalibrationAndAlertTests(PatrolServiceFixture):
    def test_alert_fragments_span_minutes_and_report_pending_segments(self) -> None:
        view = self.patrol.query_alerts({"interval": interval(0, 0, 2, 0)})
        fragments = view["alert_fragments"]
        # Fragment 1: minute 0 seconds 10..12; fragment 2: 0:58..1:01.
        self.assertEqual(len(fragments), 2)
        self.assertEqual(fragments[0]["interval"], interval(0, 10, 0, 13))
        self.assertEqual(fragments[1]["interval"], interval(0, 58, 1, 2))
        self.assertEqual(
            [s["second"] for s in fragments[1]["seconds"]],
            [58, 59, 0, 1],
        )
        # Nothing inspected yet: every alert second is pending review.
        self.assertEqual(view["pending_segments"], [f["interval"] for f in fragments])

    def test_calibration_changes_adjusted_values_but_not_announcements(self) -> None:
        # A correction of -3 drops the 72s to 69 (no longer alert) while the
        # stored final announcement still reports the original 72.
        sheet, status = self.patrol.register_calibration(
            {
                "calibration_id": "CAL-1",
                "station": "A",
                "start_minute": 0,
                "end_minute": 1,
                "correction_db": -3,
            }
        )
        self.assertEqual(status, 201)
        self.assertEqual(sheet["status"], "active")
        final = self.rt.get_announcement(0)
        self.assertEqual(final["seconds"][10]["value"], 72)

        view = self.patrol.query_alerts({"interval": interval(0, 0, 2, 0)})
        # First fragment disappears; the 0:58..1:01 fragment (B-driven) stays.
        self.assertEqual(len(view["alert_fragments"]), 1)
        self.assertEqual(view["alert_fragments"][0]["interval"], interval(0, 58, 1, 2))

        # Withdrawing the sheet restores the original calibrated view.
        self.patrol.withdraw_calibration("CAL-1")
        view = self.patrol.query_alerts({"interval": interval(0, 0, 2, 0)})
        self.assertEqual(len(view["alert_fragments"]), 2)

    def test_latest_active_sheet_wins_and_withdrawal_is_idempotent(self) -> None:
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-OLD",
                "station": "A",
                "start_minute": 0,
                "end_minute": 1,
                "correction_db": -1,
            }
        )
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-NEW",
                "station": "A",
                "start_minute": 0,
                "end_minute": 1,
                "correction_db": -3,
            }
        )
        view = self.patrol.query_alerts({"interval": interval(0, 10, 0, 13)})
        self.assertEqual(view["alert_fragments"], [])  # 72-3=69

        first = self.patrol.withdraw_calibration("CAL-NEW")
        self.assertEqual(first["status"], "withdrawn")
        # Repeated withdrawal returns the frozen first result.
        second = self.patrol.withdraw_calibration("CAL-NEW", {"reason": "again"})
        self.assertEqual(second["withdrawn_at"], first["withdrawn_at"])
        # The older -1 sheet now governs: 72-1=71 still alerts.
        view = self.patrol.query_alerts({"interval": interval(0, 10, 0, 13)})
        self.assertEqual(len(view["alert_fragments"]), 1)

    def test_calibration_requires_announced_minutes(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.patrol.register_calibration(
                {
                    "calibration_id": "CAL-FUTURE",
                    "station": "A",
                    "start_minute": 5,
                    "end_minute": 6,
                    "correction_db": 1,
                }
            )
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "MINUTE_NOT_ANNOUNCED")

    def test_calibration_idempotent_same_content_conflict_on_change(self) -> None:
        payload = {
            "calibration_id": "CAL-X",
            "station": "A",
            "start_minute": 0,
            "end_minute": 1,
            "correction_db": 1,
        }
        first, status = self.patrol.register_calibration(payload)
        self.assertEqual(status, 201)
        replay, replay_status = self.patrol.register_calibration(dict(payload))
        self.assertEqual(replay_status, 200)
        self.assertEqual(replay["registered_at"], first["registered_at"])
        with self.assertRaises(ProtocolError) as ctx:
            self.patrol.register_calibration({**payload, "correction_db": 2})
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "CALIBRATION_CONTENT_CONFLICT")

    def test_query_rejects_unannounced_interval(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.patrol.query_alerts({"interval": interval(0, 0, 9, 0)})
        self.assertEqual(ctx.exception.code, "SECOND_NOT_ANNOUNCED")

    def test_vacancy_stays_vacant_under_calibration(self) -> None:
        # Add a minute where B has an explicit empty second and only A reports.
        records = []
        for second in range(60):
            records.append(make_observation("A", 2, second, "value", 40))
            records.append(make_observation("B", 2, second, "empty"))
        ingest(self.rt, records)
        publish(self.rt, 1)
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-B",
                "station": "B",
                "start_minute": 2,
                "end_minute": 3,
                "correction_db": 30,
            }
        )
        view = self.patrol.query_alerts({"interval": interval(2, 0, 3, 0)})
        self.assertEqual(view["alert_fragments"], [])
        row = self.patrol.state["seconds"][str(2 * 60)]
        self.assertEqual(row["stations"], ["A"])
        self.assertEqual(row["value"], 40)


class ClaimReturnTests(PatrolServiceFixture):
    def _claim(self, claim_id: str = "JOB-1", iv: dict[int, int] | None = None):
        return self.patrol.claim(
            {
                "claim_id": claim_id,
                "interval": iv or interval(0, 10, 0, 13),
            }
        )

    def test_claim_snapshot_and_successful_return(self) -> None:
        claim, status = self._claim()
        self.assertEqual(status, 201)
        self.assertEqual(
            [(s["minute"], s["second"], s["value"]) for s in claim["snapshot"]["seconds"]],
            [(0, 10, 72), (0, 11, 72), (0, 12, 72)],
        )
        self.assertEqual(claim["snapshot"]["seconds"][0]["max_stations"], ["A"])

        result = self.patrol.return_claim("JOB-1", {"inspector": "ranger-1"})
        first = result["first_return"]
        self.assertEqual(first["counted_segments"], [interval(0, 10, 0, 13)])
        self.assertEqual(first["not_counted_segments"], [])
        self.assertEqual(result["status"], "returned")

        # The completed seconds no longer need review.
        view = self.patrol.query_alerts({"interval": interval(0, 10, 0, 13)})
        self.assertEqual(view["pending_segments"], [])
        self.assertEqual(len(view["alert_fragments"]), 1)

    def test_repeated_return_replays_first_result(self) -> None:
        self._claim()
        first = self.patrol.return_claim("JOB-1")["first_return"]
        second = self.patrol.return_claim("JOB-1", {"inspector": "someone-else"})
        self.assertEqual(second["first_return"], first)

    def test_changed_evidence_excludes_seconds_and_lapses_completion(self) -> None:
        self._claim()
        # While the ranger is en route, station A is recalibrated: 72 -> 69.
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-EN-ROUTE",
                "station": "A",
                "start_minute": 0,
                "end_minute": 1,
                "correction_db": -3,
            }
        )
        result = self.patrol.return_claim("JOB-1")["first_return"]
        self.assertEqual(result["counted_segments"], [])
        self.assertEqual(result["not_counted_segments"], [interval(0, 10, 0, 13)])
        self.assertTrue(all(r["reason"] == "no_longer_alert" for r in result["not_counted_reasons"]))

        # Restore the original value: the alert comes back and must be
        # inspected again -- restoration never revives old completion.
        self.patrol.withdraw_calibration("CAL-EN-ROUTE")
        view = self.patrol.query_alerts({"interval": interval(0, 10, 0, 13)})
        self.assertEqual(view["pending_segments"], [interval(0, 10, 0, 13)])

    def test_completion_lapses_when_evidence_changes_then_requires_recheck(self) -> None:
        self._claim()
        self.patrol.return_claim("JOB-1")
        # Completed while value=72.  A +1 correction changes the evidence
        # (value becomes 73) even though the alert itself persists.
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-DRIFT",
                "station": "A",
                "start_minute": 0,
                "end_minute": 1,
                "correction_db": 1,
            }
        )
        view = self.patrol.query_alerts({"interval": interval(0, 10, 0, 13)})
        self.assertEqual(view["pending_segments"], [interval(0, 10, 0, 13)])
        completion = self.patrol.state["claims"]["JOB-1"]["completions"][0]
        self.assertIsNotNone(completion["lapsed_at"])

        # Undo the drift: same 72/A evidence as before, but the lapse stands.
        self.patrol.withdraw_calibration("CAL-DRIFT")
        view = self.patrol.query_alerts({"interval": interval(0, 10, 0, 13)})
        self.assertEqual(view["pending_segments"], [interval(0, 10, 0, 13)])

        # A fresh claim + return completes the work again.
        claim, status = self.patrol.claim(
            {"claim_id": "JOB-2", "interval": interval(0, 10, 0, 13)}
        )
        self.assertEqual(status, 201)
        again = self.patrol.return_claim("JOB-2")["first_return"]
        self.assertEqual(again["counted_segments"], [interval(0, 10, 0, 13)])
        view = self.patrol.query_alerts({"interval": interval(0, 10, 0, 13)})
        self.assertEqual(view["pending_segments"], [])

    def test_alert_boundary_move_keeps_evidence_unchanged_completion(self) -> None:
        # Complete seconds 10..12 first.
        self._claim()
        self.patrol.return_claim("JOB-1")
        # Move an *unrelated* boundary: +25 on B leaves the quiet baseline
        # (40+25=65) below the threshold, but the loud B seconds 58..59 change
        # (71+25=96).  At seconds 10..12 B reads 50+25=75 and overtakes A's 72,
        # so use a region where A alone is loud: correction here must not alter
        # the A=72 evidence while other alert boundaries move.  Instead apply
        # the correction only to minute 1, whose alert fragment belongs to B.
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-M1",
                "station": "B",
                "start_minute": 1,
                "end_minute": 2,
                "correction_db": -10,
            }
        )
        # Minute 1 B 73-10=63: the cross-minute fragment's minute-1 tail drops
        # below 70, so the fragment boundary moves (now ends at 1:00).
        view = self.patrol.query_alerts({"interval": interval(0, 0, 2, 0)})
        fragment_intervals = [f["interval"] for f in view["alert_fragments"]]
        self.assertIn(interval(0, 10, 0, 13), fragment_intervals)
        completed_fragment = next(
            f for f in view["alert_fragments"] if f["interval"] == interval(0, 10, 0, 13)
        )
        # Its own value (72) and max station set (A) never changed, so the
        # completion still covers every second and nothing is pending.
        self.assertEqual(completed_fragment["pending_segments"], [])
        completion = self.patrol.state["claims"]["JOB-1"]["completions"][0]
        self.assertIsNone(completion["lapsed_at"])

    def test_overlapping_claims_allowed_but_completed_seconds_are_not_reclaimable(self) -> None:
        first, _ = self.patrol.claim(
            {"claim_id": "JOB-A", "interval": interval(0, 58, 1, 2)}
        )
        self.assertEqual(len(first["snapshot"]["seconds"]), 4)
        # Overlapping claim over the same still-pending seconds is fine.
        second, status = self.patrol.claim(
            {"claim_id": "JOB-B", "interval": interval(0, 59, 1, 1)}
        )
        self.assertEqual(status, 201)
        # The first ranger finishes; seconds 58..1:01 are now completed.
        self.patrol.return_claim("JOB-A")
        with self.assertRaises(ProtocolError) as ctx:
            self.patrol.claim(
                {"claim_id": "JOB-C", "interval": interval(0, 58, 1, 2)}
            )
        self.assertEqual(ctx.exception.code, "SECOND_NOT_PENDING")

    def test_claim_rejects_non_alert_and_unannounced_seconds(self) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.patrol.claim({"claim_id": "BAD-1", "interval": interval(0, 0, 0, 3)})
        self.assertEqual(ctx.exception.code, "SECOND_NOT_ALERT")
        with self.assertRaises(ProtocolError) as ctx:
            self.patrol.claim({"claim_id": "BAD-2", "interval": interval(8, 0, 8, 2)})
        self.assertEqual(ctx.exception.code, "SECOND_NOT_ANNOUNCED")

    def test_claim_idempotent_same_content_conflict_on_change(self) -> None:
        payload = {"claim_id": "JOB-IDEM", "interval": interval(0, 10, 0, 13)}
        first, status = self.patrol.claim(payload)
        self.assertEqual(status, 201)
        replay, replay_status = self.patrol.claim(dict(payload))
        self.assertEqual(replay_status, 200)
        self.assertEqual(replay["created_at"], first["created_at"])
        with self.assertRaises(ProtocolError) as ctx:
            self.patrol.claim(
                {"claim_id": "JOB-IDEM", "interval": interval(0, 11, 0, 13)}
            )
        self.assertEqual(ctx.exception.code, "CLAIM_CONTENT_CONFLICT")

    def test_max_station_set_change_is_evidence_change(self) -> None:
        # At 0:10 A=72, B=50.  A +30 correction on B creates a tie (72/72);
        # the max-station set changes from [A] to [A,B].
        self.patrol.claim({"claim_id": "JOB-TIE", "interval": interval(0, 10, 0, 11)})
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-TIE",
                "station": "B",
                "start_minute": 0,
                "end_minute": 1,
                "correction_db": 22,
            }
        )
        result = self.patrol.return_claim("JOB-TIE")["first_return"]
        self.assertEqual(result["not_counted_segments"], [interval(0, 10, 0, 11)])
        self.assertEqual(result["not_counted_reasons"][0]["reason"], "evidence_changed")
        evidence = self.patrol.state["seconds"][str(10)]
        self.assertEqual(evidence["stations"], ["A", "B"])
        self.assertEqual(evidence["value"], 72)


class RestartTests(PatrolServiceFixture):
    def _restart(self) -> ServerRuntime:
        self.rt.stop()
        rt2 = build_runtime(self.root)
        # Finals replay and patrol state reload.
        self.assertEqual(sorted(rt2.finals), [0, 1])
        return rt2

    def test_state_and_receipts_survive_restart(self) -> None:
        self.patrol.register_calibration(
            {
                "calibration_id": "CAL-KEEP",
                "station": "A",
                "start_minute": 0,
                "end_minute": 1,
                "correction_db": -1,
            }
        )
        self.patrol.claim({"claim_id": "JOB-KEEP", "interval": interval(0, 10, 0, 13)})
        self.patrol.return_claim("JOB-KEEP")

        rt2 = self._restart()
        try:
            sheet = rt2.patrol_get_calibration("CAL-KEEP")
            self.assertEqual(sheet["correction_db"], -1)
            claim = rt2.patrol_get_claim("JOB-KEEP")
            self.assertEqual(claim["status"], "returned")
            self.assertEqual(
                claim["first_return"]["counted_segments"], [interval(0, 10, 0, 13)]
            )
            # Re-return after restart still yields the frozen first result.
            again = rt2.patrol_return_claim("JOB-KEEP")
            self.assertEqual(again["first_return"], claim["first_return"])
            # The derived read model is intact and completion still covers.
            view = rt2.patrol_query_alerts({"interval": interval(0, 10, 0, 13)})
            self.assertEqual(view["pending_segments"], [])
        finally:
            rt2.stop()

    def test_new_announcement_after_restart_feeds_patrol(self) -> None:
        rt2 = self._restart()
        try:
            ingest(rt2, quiet_minute("A", 2, value=80) + quiet_minute("B", 2, value=40))
            publish(rt2, 1)
            view = rt2.patrol_query_alerts({"interval": interval(2, 0, 3, 0)})
            self.assertEqual(view["alert_fragments"][0]["interval"], interval(2, 0, 3, 0))
        finally:
            rt2.stop()


# ---------------------------------------------------------------------------
# Real HTTP surface tests
# ---------------------------------------------------------------------------


class PatrolHttpTests(PatrolServiceFixture):
    def setUp(self) -> None:
        super().setUp()
        self.http = HttpHarness(self.rt)

    def tearDown(self) -> None:
        self.http.stop()
        super().tearDown()

    def test_full_workflow_over_http_including_get_forms_and_errors(self) -> None:
        # Register a calibration (201) and replay it (200).
        payload = {
            "calibration_id": "CAL-HTTP",
            "station": "A",
            "start_minute": 0,
            "end_minute": 1,
            "correction_db": -3,
        }
        created = post_json(self.http.base, "/v1/patrol/calibrations", payload)
        self.assertEqual(created["status"], "active")
        replay = post_json(self.http.base, "/v1/patrol/calibrations", payload)
        self.assertEqual(replay["registered_at"], created["registered_at"])

        # Conflict on changed content with same id.
        with self.assertRaises(ApiError) as ctx:
            post_json(
                self.http.base,
                "/v1/patrol/calibrations",
                {**payload, "correction_db": -4},
            )
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.body["code"], "CALIBRATION_CONTENT_CONFLICT")

        # Withdraw twice; both return the first outcome.
        withdrawn = post_json(
            self.http.base, "/v1/patrol/calibrations/CAL-HTTP/withdraw", {}
        )
        self.assertEqual(withdrawn["status"], "withdrawn")
        withdrawn_again = post_json(
            self.http.base, "/v1/patrol/calibrations/CAL-HTTP/withdraw", {}
        )
        self.assertEqual(withdrawn_again["withdrawn_at"], withdrawn["withdrawn_at"])

        # Query via POST and GET; the GET form uses minute/second query params.
        post_view = post_json(
            self.http.base,
            "/v1/patrol/alerts",
            {"interval": interval(0, 58, 1, 2)},
        )
        get_view = get_json(
            self.http.base,
            "/v1/patrol/alerts",
            query={
                "start_minute": 0,
                "start_second": 58,
                "end_minute": 1,
                "end_second": 2,
            },
        )
        self.assertEqual(get_view["alert_fragments"], post_view["alert_fragments"])
        self.assertEqual(
            post_view["alert_fragments"][0]["seconds"][0],
            {
                "minute": 0,
                "second": 58,
                "value": 71,
                "max_stations": ["B"],
                "alert": True,
                "station_values": [
                    {"station": "A", "db": 60},
                    {"station": "B", "db": 71},
                ],
            },
        )

        # Claim, then return; receipts stay available by id.
        claim = post_json(
            self.http.base,
            "/v1/patrol/claims",
            {"claim_id": "JOB-HTTP", "interval": interval(0, 58, 1, 2)},
        )
        self.assertEqual(len(claim["snapshot"]["seconds"]), 4)
        returned = post_json(self.http.base, "/v1/patrol/claims/JOB-HTTP/return", {})
        self.assertEqual(
            returned["first_return"]["counted_segments"], [interval(0, 58, 1, 2)]
        )
        fetched = get_json(self.http.base, "/v1/patrol/claims/JOB-HTTP")
        self.assertEqual(fetched["first_return"], returned["first_return"])
        # Original claim content is retained on the receipt.
        self.assertEqual(fetched["interval"], interval(0, 58, 1, 2))

        # The pending segment is gone; calibration and claim lists work.
        view = post_json(
            self.http.base,
            "/v1/patrol/alerts",
            {"interval": interval(0, 58, 1, 2)},
        )
        self.assertEqual(view["pending_segments"], [])
        self.assertEqual(
            [c["calibration_id"] for c in get_json(self.http.base, "/v1/patrol/calibrations")["calibrations"]],
            ["CAL-HTTP"],
        )

    def test_unknown_resources_are_404(self) -> None:
        with self.assertRaises(ApiError) as ctx:
            get_json(self.http.base, "/v1/patrol/calibrations/NOPE")
        self.assertEqual(ctx.exception.status, 404)
        with self.assertRaises(ApiError) as ctx:
            get_json(self.http.base, "/v1/patrol/claims/NOPE")
        self.assertEqual(ctx.exception.status, 404)
        with self.assertRaises(ApiError) as ctx:
            post_json(self.http.base, "/v1/patrol/claims/NOPE/return", {})
        self.assertEqual(ctx.exception.status, 404)

    def test_concurrent_requests_are_serialized_consistently(self) -> None:
        # Overlapping claims are explicitly allowed: distinct jobs may reserve
        # the same still-pending seconds concurrently.  The serialization
        # guarantee is that same-id concurrent creates resolve to exactly one
        # stored claim and every response is a consistent state.
        errors: list[Exception] = []

        def overlapping(job: str) -> None:
            try:
                post_json(
                    self.http.base,
                    "/v1/patrol/claims",
                    {"claim_id": job, "interval": interval(0, 10, 0, 13)},
                )
            except ApiError as exc:
                errors.append(exc)

        threads = [
            threading.Thread(target=overlapping, args=(f"JOB-CONC-{i}",)) for i in range(6)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        claims = get_json(self.http.base, "/v1/patrol/claims")["claims"]
        self.assertEqual(len(claims), 6)

        # Concurrent replays of one id must all return the single original.
        replay_errors: list[ApiError] = []

        def replay_same_id() -> None:
            try:
                post_json(
                    self.http.base,
                    "/v1/patrol/claims",
                    {"claim_id": "JOB-CONC-0", "interval": interval(0, 10, 0, 13)},
                )
            except ApiError as exc:
                replay_errors.append(exc)

        replicas = [threading.Thread(target=replay_same_id) for _ in range(6)]
        for thread in replicas:
            thread.start()
        for thread in replicas:
            thread.join()
        self.assertEqual(replay_errors, [])
        claims = get_json(self.http.base, "/v1/patrol/claims")["claims"]
        self.assertEqual(len(claims), 6)
        # None of the jobs has been returned, so every alert second is still
        # pending review despite the six overlapping claims.
        view = post_json(
            self.http.base,
            "/v1/patrol/alerts",
            {"interval": interval(0, 10, 0, 13)},
        )
        self.assertEqual(view["pending_segments"], [interval(0, 10, 0, 13)])


if __name__ == "__main__":
    unittest.main()

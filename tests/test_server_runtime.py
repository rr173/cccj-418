import tempfile
import unittest
from pathlib import Path

from park_sound.demo import minute_records
from park_sound.model import make_observation
from park_sound.server import ServerRuntime


class ServerOrderingAndIsolationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.runtime = ServerRuntime(
            self.root / "server",
            initial_coverage=("A", "B"),
            initial_minute=0,
            isolation_wait_seconds=0.01,
            tick_seconds=0.01,
            announce_stdout=False,
        )

    def tearDown(self):
        self.runtime.stop()
        self.temp.cleanup()

    def _ingest(self, records):
        result = self.runtime.ingest_records({"station_id": None, "records": records})
        self.assertTrue(result["ok"], result)

    def test_later_ready_minute_cannot_overtake_blocked_previous(self):
        # Minute 0: A has 0..58, B has all seconds with sec59=4.
        a0 = [make_observation("A", 0, s, "value", 50 + s) for s in range(59)]
        b0 = minute_records("B", 0, value=45, overrides={59: 4})
        self._ingest(a0 + b0)

        # Explicit future rotation and complete minute 1.
        directive = self.runtime.add_schedule(
            {"effective_minute": 1, "stations": ["B", "C"], "note": "test rotation"}
        )
        self.assertEqual(directive["stations"], ["B", "C"])
        self._ingest(minute_records("B", 1, value=35))
        self._ingest(minute_records("C", 1, value=36))

        with self.runtime.lock:
            self.runtime._publish_next_locked()
            self.runtime._publish_next_locked()
        self.assertEqual(self.runtime.finals, {})

        # Register isolation with zero wait: missing A:0:59 becomes vacancy.
        evidence = self.runtime.register_isolation(
            {
                "station_id": "A",
                "interval": {
                    "start_minute": 0,
                    "start_second": 0,
                    "end_minute": 0,
                    "end_second": 59,
                },
                "wait_seconds": 0,
                "reason": "unit test isolation",
            }
        )
        self.assertEqual(evidence["case"]["status"], "closed")

        with self.runtime.lock:
            self.runtime._publish_next_locked()  # publish minute 0
            self.runtime._publish_next_locked()  # then minute 1

        self.assertEqual(sorted(self.runtime.finals), [0, 1])
        m0_59 = next(s for s in self.runtime.finals[0]["seconds"] if s["second"] == 59)
        self.assertEqual(m0_59["state"], "value")
        self.assertEqual(m0_59["value"], 4)
        self.assertEqual(m0_59["winner"], ["B"])
        self.assertEqual(self.runtime.finals[0]["coverage_stations"], ["A", "B"])
        self.assertEqual(self.runtime.finals[1]["coverage_stations"], ["B", "C"])

        # Exactly-once publication does not duplicate an already finalized minute.
        with self.runtime.lock:
            self.runtime._publish_next_locked()
        self.assertEqual(len(self.runtime.final_log.read_text(encoding="utf-8").splitlines()), 2)

    def test_existing_pending_value_is_adopted_before_defaulting(self):
        a0 = [make_observation("A", 0, s, "value", 50 + s) for s in range(59)]
        a59 = make_observation("A", 0, 59, "value", 9)
        b0 = minute_records("B", 0, value=45, overrides={59: 4})
        self._ingest(a0 + [a59] + b0)

        with self.runtime.lock:
            self.runtime._publish_next_locked()
        self.assertIn(0, self.runtime.finals)
        sec59 = next(s for s in self.runtime.finals[0]["seconds"] if s["second"] == 59)
        self.assertEqual(sec59["value"], 9)
        self.assertEqual(sec59["winner"], ["A"])

    def test_restart_replays_final_log_without_duplicate(self):
        records = minute_records("A", 0, value=10) + minute_records("B", 0, value=20)
        self._ingest(records)
        with self.runtime.lock:
            self.runtime._publish_next_locked()
        self.assertIn(0, self.runtime.finals)
        self.runtime.stop()

        restarted = ServerRuntime(
            self.root / "server",
            initial_coverage=("A", "B"),
            initial_minute=0,
            isolation_wait_seconds=0.01,
            announce_stdout=False,
        )
        try:
            self.assertIn(0, restarted.finals)
            self.assertEqual(restarted.state["publication_cursor"], 1)

            restarted.add_schedule(
                {"effective_minute": 1, "stations": ["B", "C"]}
            )
            restarted.ingest_records(
                {"records": minute_records("B", 1, value=30) + minute_records("C", 1, value=40)}
            )
            with restarted.lock:
                restarted._publish_next_locked()
            self.assertEqual(sorted(restarted.finals), [0, 1])
            lines = (restarted.final_log).read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(lines), 2)
        finally:
            restarted.stop()


if __name__ == "__main__":
    unittest.main()

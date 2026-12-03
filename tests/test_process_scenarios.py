import tempfile
import unittest
from pathlib import Path

from park_sound.demo import run_case


class ProcessScenarioTests(unittest.TestCase):
    """Real OS processes: one server plus three station processes per case."""

    def test_autonomous_stations_generate_two_ordered_minutes(self):
        with tempfile.TemporaryDirectory(prefix="park-test-auto-") as tmp:
            result = run_case("autonomous", Path(tmp) / "case")
            self.assertEqual(result["final_order"], [0, 1])

    def test_retransmit_pending_value_wins_and_minutes_are_ordered(self):
        with tempfile.TemporaryDirectory(prefix="park-test-retransmit-") as tmp:
            result = run_case("retransmit", Path(tmp) / "case")
            self.assertEqual(result["minute0_sec59"]["value"], 9)
            self.assertEqual(result["final_order"], [0, 1])

    def test_no_pending_falls_back_to_b_value_four(self):
        with tempfile.TemporaryDirectory(prefix="park-test-no-pending-") as tmp:
            result = run_case("no-pending", Path(tmp) / "case")
            self.assertEqual(result["minute0_sec59"]["value"], 4)
            self.assertEqual(result["final_order"], [0, 1])

    def test_custody_export_adopts_local_pending_value(self):
        with tempfile.TemporaryDirectory(prefix="park-test-custody-") as tmp:
            result = run_case("custody", Path(tmp) / "case")
            self.assertEqual(result["minute0_sec59"]["value"], 9)
            self.assertEqual(result["final_order"], [0, 1])

    def test_station_crash_restart_resumes_durable_outbox(self):
        with tempfile.TemporaryDirectory(prefix="park-test-restart-") as tmp:
            result = run_case("restart", Path(tmp) / "case")
            self.assertEqual(result["minute0_sec59"]["value"], 99)
            self.assertEqual(result["final_order"], [0])


if __name__ == "__main__":
    unittest.main()

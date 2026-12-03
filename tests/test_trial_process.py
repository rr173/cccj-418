"""Real OS process coverage for the trial (试音) feature.

Starts the actual ``park_sound.server`` process and two actual
``park_sound.console`` processes (plus a console restart), drives the offline
trial/report/return flow and restarts the server against the same data
directory.
"""

import tempfile
import unittest
from pathlib import Path

from park_sound.demo import run_case


class TrialProcessScenarioTests(unittest.TestCase):
    def test_two_consoles_offline_report_return_and_restart(self):
        with tempfile.TemporaryDirectory(prefix="park-test-trial-") as tmp:
            result = run_case("trial", Path(tmp) / "trial")
            self.assertEqual(result["total_trials"], 8)
            self.assertEqual(result["confirmed_used"], 4)
            self.assertEqual(result["held"], 0)
            self.assertEqual(result["available"], 4)
            self.assertEqual(result["console_a_offline_trials"], 2)
            self.assertTrue(result["restart_no_rollback"])


if __name__ == "__main__":
    unittest.main()

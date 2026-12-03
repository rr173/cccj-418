"""Real OS process coverage for the event permit HTTP business.

Starts the actual ``park_sound.server`` process (no station processes are
needed because observations are submitted directly to /v1/records), drives the
account/permit HTTP API, and restarts the server against the same data
directory to verify durable, exactly-once permit write-offs.
"""

import tempfile
import unittest
from pathlib import Path

from park_sound.demo import run_case


class PermitProcessScenarioTests(unittest.TestCase):
    def test_permit_quota_settlement_cancel_and_server_restart(self):
        with tempfile.TemporaryDirectory(prefix="park-test-permit-") as tmp:
            result = run_case("permit", Path(tmp) / "permit")
            self.assertEqual(result["settled_minutes"], [2, 3, 4])
            self.assertEqual(result["released_minutes"], [5])
            self.assertEqual(
                result["deductions_by_account"], {"acct-a": 10, "acct-b": 121}
            )
            self.assertEqual(result["total_deducted"], 131)
            self.assertTrue(result["restart_no_double_charge"])


if __name__ == "__main__":
    unittest.main()

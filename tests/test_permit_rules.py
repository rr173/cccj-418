"""Pure rule tests for activity permit reservation feasibility and booking."""

import unittest

from park_sound.permit import (
    RESERVE_UNITS_PER_MINUTE,
    assign_minute_charges,
    chargeable_seconds,
    parse_permit_request,
    reservation_feasible,
)
from park_sound.model import ProtocolError


class FlowFeasibilityTests(unittest.TestCase):
    def test_single_demand_splits_across_accounts(self):
        demands = [(60, ["a", "b"])]
        self.assertTrue(reservation_feasible(demands, {"a": 30, "b": 30}))
        self.assertTrue(reservation_feasible(demands, {"a": 60, "b": 0}))
        self.assertFalse(reservation_feasible(demands, {"a": 59, "b": 0}))

    def test_shared_bottleneck_between_permits(self):
        # P2 can only use a and needs 60; P1 may use a or b and needs 60.
        demands = [(60, ["a"]), (60, ["a", "b"])]
        self.assertTrue(reservation_feasible(demands, {"a": 60, "b": 60}))
        # a is fully consumed by P2; b alone cannot cover P1's 60.
        self.assertFalse(reservation_feasible(demands, {"a": 60, "b": 59}))
        # Total capacity is enough but the restricted demand cannot route.
        self.assertFalse(reservation_feasible(demands, {"a": 60, "b": 0, "c": 1000}))

    def test_aggregated_demands_equivalent_to_per_minute(self):
        per_minute = [(60, ["a", "b"])] * 3
        aggregated = [(180, ["a", "b"])]
        caps = {"a": 100, "b": 80}
        self.assertEqual(
            reservation_feasible(per_minute, caps),
            reservation_feasible(aggregated, caps),
        )
        self.assertTrue(reservation_feasible(per_minute, caps))
        self.assertFalse(reservation_feasible([(180, ["a"])], {"a": 179}))

    def test_zero_demand_is_feasible(self):
        self.assertTrue(reservation_feasible([(0, ["a"])], {"a": 0}))
        self.assertTrue(reservation_feasible([], {}))


class GreedyBookingTests(unittest.TestCase):
    def _charges(self, count, *, start_second=0, db=70):
        return [{"second": start_second + i, "db": db} for i in range(count)]

    def test_lex_first_account_fills_up_to_quota_then_spills(self):
        assignments = assign_minute_charges(
            charge_seconds=self._charges(10),
            account_ids=["b", "a"],  # wire order must not matter
            quotas={"a": 5, "b": 100},
            deducted={"a": 0, "b": 0},
            other_demands=[],
        )
        self.assertEqual([row["account_id"] for row in assignments], ["a"] * 5 + ["b"] * 5)
        self.assertEqual([row["second"] for row in assignments], list(range(10)))

    def test_lex_first_account_is_skipped_when_other_minutes_need_it(self):
        # One charge for the settling minute; another pending minute restricted
        # to account "a" still needs its full 60 units.  Choosing lex-first a
        # would leave only 59 for that minute, so the charge must go to b.
        assignments = assign_minute_charges(
            charge_seconds=self._charges(1),
            account_ids=["a", "b"],
            quotas={"a": 60, "b": 100},
            deducted={"a": 0, "b": 0},
            other_demands=[(RESERVE_UNITS_PER_MINUTE, ["a"])],
        )
        self.assertEqual(assignments[0]["account_id"], "b")

    def test_shared_account_deductions_shrink_other_minutes_capacity(self):
        # Earlier settled charges already consumed 50 of a's 60; the settling
        # minute has 20 charges and there is no other demand.  a takes the 10
        # units it still has, then b takes the rest.
        assignments = assign_minute_charges(
            charge_seconds=self._charges(20),
            account_ids=["a", "b"],
            quotas={"a": 60, "b": 1000},
            deducted={"a": 50, "b": 0},
            other_demands=[],
        )
        accounts = [row["account_id"] for row in assignments]
        self.assertEqual(accounts, ["a"] * 10 + ["b"] * 10)

    def test_every_charge_is_one_unit_and_rows_carry_db(self):
        assignments = assign_minute_charges(
            charge_seconds=[{"second": 59, "db": 88}],
            account_ids=["z", "a"],
            quotas={"a": 10, "z": 10},
            deducted={},
            other_demands=[],
        )
        # Lexicographic order puts "a" before "z".
        self.assertEqual(assignments[0], {"second": 59, "db": 88, "account_id": "a"})

    def test_invariant_break_raises(self):
        with self.assertRaises(ProtocolError):
            assign_minute_charges(
                charge_seconds=self._charges(2),
                account_ids=["a"],
                quotas={"a": 1},
                deducted={"a": 0},
                other_demands=[],
            )


class ChargeExtractionTests(unittest.TestCase):
    def test_threshold_boundary_and_states(self):
        announcement = {
            "seconds": [
                {"second": 0, "state": "value", "value": 60},   # reaches threshold
                {"second": 1, "state": "value", "value": 59},   # below
                {"second": 2, "state": "value", "value": -10},  # below negative threshold
                {"second": 3, "state": "empty", "value": None},
                {"second": 4, "state": "value", "value": 1000},
                {"second": 5, "state": "pending", "value": None},
            ]
        }
        rows = chargeable_seconds(announcement, 60)
        self.assertEqual([row["second"] for row in rows], [0, 4])

        rows_zero = chargeable_seconds(announcement, 0)
        self.assertEqual([row["second"] for row in rows_zero], [0, 1, 4])

        rows_neg = chargeable_seconds(announcement, -10)
        self.assertEqual([row["second"] for row in rows_neg], [0, 1, 2, 4])


class PermitRequestParsingTests(unittest.TestCase):
    def test_canonical_sorted_accounts_and_digest_stable(self):
        first = parse_permit_request(
            {
                "permit_id": "P-1",
                "start_minute": 10,
                "end_minute": 12,
                "threshold_db": 60,
                "account_ids": ["b", "a", "a"],
            }
        )
        second = parse_permit_request(
            {
                "permit_id": "P-1",
                "end_minute": 12,
                "start_minute": 10,
                "threshold_db": 60,
                "accounts": ["a", "b"],
            }
        )
        self.assertEqual(first["account_ids"], ["a", "b"])
        self.assertEqual(first["content_sha256"], second["content_sha256"])

    def test_rejects_bad_intervals_and_fields(self):
        base = {
            "permit_id": "P",
            "start_minute": 5,
            "end_minute": 5,
            "threshold_db": 60,
            "account_ids": ["a"],
        }
        with self.assertRaises(ProtocolError):
            parse_permit_request(base)
        with self.assertRaises(ProtocolError):
            parse_permit_request({**base, "end_minute": 4})
        with self.assertRaises(ProtocolError):
            parse_permit_request({**base, "threshold_db": 60.5})
        with self.assertRaises(ProtocolError):
            parse_permit_request({**base, "account_ids": []})
        with self.assertRaises(ProtocolError):
            parse_permit_request({**base, "account_ids": [""]})
        with self.assertRaises(ProtocolError):
            parse_permit_request({**base, "permit_id": 123})


if __name__ == "__main__":
    unittest.main()

import unittest

from park_sound.model import (
    build_final_announcement,
    evaluate_second,
    final_second,
    make_directive,
    make_observation,
    resolve_coverage,
    validate_interval,
)


class CoverageRuleTests(unittest.TestCase):
    def test_future_directive_does_not_change_old_minute(self):
        directives = [
            make_directive(0, ["A", "B"], directive_id="d0"),
            make_directive(1, ["B", "C"], directive_id="d1"),
        ]
        self.assertEqual(resolve_coverage(directives, 0), ["A", "B"])
        self.assertEqual(resolve_coverage(directives, 1), ["B", "C"])
        self.assertEqual(resolve_coverage(directives, 2), ["B", "C"])

    def test_removing_station_from_later_minute_is_append_only(self):
        directives = [
            make_directive(0, ["A", "B"], directive_id="d0"),
            make_directive(5, ["A", "B", "C"], directive_id="d1"),
            make_directive(10, ["B", "C"], directive_id="d2"),
        ]
        self.assertEqual(resolve_coverage(directives, 4), ["A", "B"])
        self.assertEqual(resolve_coverage(directives, 5), ["A", "B", "C"])
        self.assertEqual(resolve_coverage(directives, 9), ["A", "B", "C"])
        self.assertEqual(resolve_coverage(directives, 10), ["B", "C"])

    def test_interval_is_bounded_and_ordered(self):
        interval = validate_interval(
            {"start_minute": 0, "start_second": 59, "end_minute": 1, "end_second": 0}
        )
        self.assertEqual(interval["start_minute"], 0)
        with self.assertRaises(ValueError):
            validate_interval(
                {"start_minute": 2, "start_second": 0, "end_minute": 1, "end_second": 59}
            )


class AggregationTests(unittest.TestCase):
    def records_for_example(self):
        records = {}
        # A and B cover minute 0.  A's only missing slot is second 59; A has 9.
        for second in range(60):
            if second != 59:
                obs = make_observation("A", 0, second, "value", 50 + second)
                records[obs["record_id"]] = obs
        a59 = make_observation("A", 0, 59, "value", 9)
        records[a59["record_id"]] = a59
        b59 = make_observation("B", 0, 59, "value", 4)
        records[b59["record_id"]] = b59
        for second in range(59):
            obs = make_observation("B", 0, second, "value", 40 + second)
            records[obs["record_id"]] = obs
        return records

    def test_pending_until_all_coverage_stations_report(self):
        records = self.records_for_example()
        del records["A:0:59"]
        view = evaluate_second(0, 59, ["A", "B"], records)
        self.assertEqual(view["state"], "pending")
        self.assertEqual(view["missing"], ["A"])

    def test_max_when_any_value_exists(self):
        records = self.records_for_example()
        view = evaluate_second(0, 59, ["A", "B"], records)
        self.assertEqual(view["state"], "value")
        self.assertEqual(view["value"], 9)
        self.assertEqual(view["winner"], ["A"])

    def test_explicit_vacancies_produce_empty_conclusion(self):
        records = {
            "A:0:3": make_observation("A", 0, 3, "empty"),
            "B:0:3": make_observation("B", 0, 3, "empty"),
        }
        view = evaluate_second(0, 3, ["A", "B"], records)
        self.assertEqual(view["state"], "empty")
        self.assertIsNone(view["value"])
        self.assertEqual(view["reports"][0]["kind"], "empty")

    def test_value_beats_explicit_empty_from_other_station(self):
        records = {
            "A:0:7": make_observation("A", 0, 7, "empty"),
            "B:0:7": make_observation("B", 0, 7, "value", 4),
        }
        view = evaluate_second(0, 7, ["A", "B"], records)
        self.assertEqual(view["state"], "value")
        self.assertEqual(view["value"], 4)
        self.assertEqual(view["winner"], ["B"])

    def test_final_contains_sixty_conclusions(self):
        records = self.records_for_example()
        directives = [make_directive(0, ["A", "B"])]
        announcement = build_final_announcement(
            0, directives, records, sequence=1, announcement_id="test"
        )
        self.assertEqual(announcement["type"], "final")
        self.assertEqual(len(announcement["seconds"]), 60)
        self.assertEqual(final_second(announcement, 59)["value"], 9)


if __name__ == "__main__":
    unittest.main()

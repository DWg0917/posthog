from datetime import datetime
from uuid import uuid4
from zoneinfo import ZoneInfo

import unittest
from unittest.mock import Mock

from tools.self_managed_deploy.analytics_probe import _arrived, _check_results, _events, _queries, check_analytics


class AnalyticsProbeTest(unittest.TestCase):
    def setUp(self):
        self.first = datetime(2026, 3, 7, 12, tzinfo=ZoneInfo("America/New_York"))
        self.events = _events(self.first, "lab_")
        self.people = {event["distinct_id"]: str(uuid4()) for event in self.events}
        self.rows = [
            [
                e["uuid"],
                e["event"],
                e["distinct_id"],
                e["properties"]["Region"],
                e["properties"]["amount"],
                self.people[e["distinct_id"]],
                self.people[e["distinct_id"]],
                self.first.date().isoformat(),
            ]
            for e in self.events
        ]

    def test_no_capture_outside_the_lab(self):
        pilot = Mock(is_cluster_lab=False)
        with self.assertRaises(ValueError):
            check_analytics(pilot, 1, "test")
        pilot.request.assert_not_called()

    def test_completed_days_follow_project_time_across_dst(self):
        queries = _queries("lab_", self.first)
        self.assertEqual(len(queries), 7)
        for query in queries.values():
            self.assertEqual(query["dateRange"], {"date_from": "2026-03-07", "date_to": "2026-03-09"})
        self.assertEqual(self.events[0]["timestamp"], "2026-03-07T12:00:00.000-05:00")
        self.assertEqual(self.events[-1]["timestamp"], "2026-03-09T12:12:00.000-04:00")

    def test_input_check_waits_for_missing_events_and_rejects_corruption(self):
        self.assertTrue(_arrived(self.events, self.rows[::-1]))
        self.assertFalse(_arrived(self.events, self.rows[1:]))
        with self.assertRaises(RuntimeError):
            _arrived(self.events, [*self.rows, self.rows[0]])
        for column, value in enumerate((str(uuid4()), "wrong", "other", "unknown", 999, str(uuid4()))):
            with self.subTest(column=column), self.assertRaises(RuntimeError):
                first = self.rows[0].copy()
                first[column] = value
                _arrived(self.events, [first, *self.rows[1:]])

    def test_waits_for_profile_replication_before_lifecycle(self):
        for profile_id, created in ((None, None), (str(uuid4()), "1970-01-01"), (self.rows[0][5], "1969-12-31")):
            with self.subTest(created=created):
                self.assertFalse(_arrived(self.events, [[*self.rows[0][:6], profile_id, created], *self.rows[1:]]))

    def test_mismatched_profile_is_not_treated_as_pending(self):
        for column, value in ((6, str(uuid4())), (7, "2026-03-08")):
            row = self.rows[0].copy()
            row[column] = value
            with self.subTest(column=column), self.assertRaisesRegex(RuntimeError, "profile"):
                _arrived(self.events, [row, *self.rows[1:]])

    def test_duplicate_series_and_wrong_unique_counts_are_visible(self):
        trends = [{"order": n, "data": counts} for n, counts in enumerate(([4, 1, 2], [3, 1, 2], [78, 9, 50]))]
        for rows in (trends + trends[:1], [trends[0], {"order": 1, "data": [4, 1, 2]}, trends[2]]):
            with self.subTest(rows=rows), self.assertRaisesRegex(RuntimeError, "trends"):
                _check_results("lab_", {"trends": rows})

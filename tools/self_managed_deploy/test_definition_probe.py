from datetime import date, timedelta

import unittest
from unittest.mock import Mock

from tools.self_managed_deploy.definition_probe import _definition, _replicated, _usage_visible, check_definitions


class DefinitionProbeTests(unittest.TestCase):
    def test_non_lab_cannot_capture_or_edit_definitions(self):
        pilot = Mock(is_cluster_lab=False)
        with self.assertRaisesRegex(ValueError, "isolated lab"):
            check_definitions(pilot, Mock(), 1, "example")
        pilot.request.assert_not_called()

    def test_selects_one_exact_definition_from_fuzzy_results(self):
        row = {"name": "shipped", "id": "event"}
        rows = [{"name": "shipped later"}, row]
        self.assertEqual(_definition(rows, "shipped"), row)
        self.assertIsNone(_definition(rows, "ship"))
        with self.assertRaisesRegex(RuntimeError, "duplicate"):
            _definition([*rows, row], "shipped")

    def test_trend_waits_for_one_matching_row_on_each_replica_of_one_shard(self):
        rows = [{"host": f"node-{n}", "event": "order", "distinct_id": "shop", "region": "华南"} for n in (4, 5, 6)]
        self.assertFalse(_replicated([], "order", "shop"))
        self.assertFalse(_replicated(rows[:2], "order", "shop"))
        self.assertTrue(_replicated(rows, "order", "shop"))
        for change in (
            {"event": "shipped"},
            {"distinct_id": "other"},
            {"region": "华东"},
            {"host": "node-2"},
            {"host": "node-5"},
        ):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                _replicated([{**rows[0], **change}, *rows[1:]], "order", "shop")

    def test_reconciles_the_usage_counter_to_unique_calendar_days(self):
        days = [{"date": (date(2025, 1, 1) + timedelta(days=i)).isoformat(), "count": int(i == 29)} for i in range(30)]
        self.assertFalse(_usage_visible({"query_usage": None}))
        self.assertFalse(_usage_visible({"query_usage": {"total": 0}}))
        self.assertTrue(_usage_visible({"query_usage": {"total": 1, "daily": days}}))
        for total, daily in (
            (1, days[1:]),
            (1, [days[1], *days[1:]]),
            (2, days),
            (1, [*days[:-1], {**days[-1], "count": 0}]),
        ):
            with self.subTest(total=total, days=len(daily)), self.assertRaisesRegex(RuntimeError, "daily counts"):
                _usage_visible({"query_usage": {"total": total, "daily": daily}})

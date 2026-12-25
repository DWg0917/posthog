from datetime import UTC, datetime
from uuid import UUID

import unittest
from unittest.mock import Mock

from posthog.entitlements.local_usage import monthly_statement


class LocalUsageTest(unittest.TestCase):
    now = datetime(2024, 3, 2, 12, tzinfo=UTC)

    def test_leap_month_and_rounding_once_per_organization(self):
        query = Mock(return_value=[(1, 10000), (2, 10000)])
        statement = monthly_statement(UUID(int=1), [2, 1], "2024-02", 1, query, now=self.now)
        self.assertEqual(query.call_count, 29)
        self.assertEqual(query.call_args.args[2], datetime(2024, 3, 1, tzinfo=UTC))
        self.assertEqual(statement["events"], 580000)
        self.assertEqual(statement["amount_fen"], 1)

    def test_current_month_ends_at_snapshot_and_zero_price_still_counts(self):
        query = Mock(return_value=[(1, 7)])
        statement = monthly_statement(UUID(int=1), [1, 2], "2024-03", 0, query, now=self.now)
        self.assertEqual(query.call_args.args, ((1, 2), datetime(2024, 3, 2, tzinfo=UTC), self.now))
        self.assertEqual(statement["events_by_team"], {1: 14, 2: 0})
        self.assertEqual(statement["amount_fen"], 0)

    def test_rejects_unrelated_duplicate_or_negative_rows(self):
        for rows in ([(2, 7)], [(1, 5), (1, 7)], [(1, -1)]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                monthly_statement(UUID(int=1), [1], "2024-03", 15, Mock(return_value=rows), now=self.now)

    def test_no_queries_for_empty_organization_or_invalid_inputs(self):
        query = Mock()
        for month, price in [("2024-04", 0), ("2024-02", -1), ("2024-2", 1)]:
            with self.assertRaises(ValueError):
                monthly_statement(UUID(int=1), [1], month, price, query, now=self.now)
        self.assertEqual(monthly_statement(UUID(int=1), [], "2024-02", 1, query, now=self.now)["events"], 0)
        query.assert_not_called()

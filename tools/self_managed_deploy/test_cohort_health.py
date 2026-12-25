import json
import base64
from uuid import UUID

import unittest
from unittest.mock import Mock

from tools.self_managed_deploy.cluster_health import ClusterChecks
from tools.self_managed_deploy.cohort_health import (
    GROUP_TOPICS,
    PREFIX,
    check_backfills,
    check_cohorts,
    input_positions,
    owner_node,
)
from tools.self_managed_deploy.realtime_cohorts import INPUTS, PARTITIONS
from tools.self_managed_deploy.test_cluster_health import node
from tools.self_managed_deploy.test_realtime_cohorts import SETTINGS, metadata


def coordination():
    def enc(s):
        return base64.b64encode(s).decode()

    return {
        "kvs": [
            {"key": enc((PREFIX + "owner").encode()), "value": enc(f"app-2/{UUID(int=2)}".encode()), "lease": 3344},
            {"key": enc((PREFIX + "store").encode()), "value": enc(UUID(int=7).bytes)},
        ]
    }


def assignment():
    return "".join(
        f"GROUP {group}\nSTATE Empty\nMEMBERS 0\nTOTAL-LAG 2\nTOPIC PARTITION CURRENT-OFFSET LOG-START-OFFSET LOG-END-OFFSET LAG\n"
        + "".join(f"{topic} {n} 8 4 {10 if n == 5 else 8} {2 if n == 5 else 0}\n" for n in range(PARTITIONS))
        for group, topic in GROUP_TOPICS.items()
    )


class TestCohortHealth(unittest.TestCase):
    def test_owner_is_leased_and_state_survives_lease_loss(self):
        state = coordination()
        self.assertEqual(owner_node(json.dumps(state)), 2)
        for field, index, value in (
            ("lease", 0, 0),
            ("lease", 1, 123),
            ("value", 0, "+"),
            ("value", 1, "AA=="),
            ("value", 0, base64.b64encode(f"app-3/{UUID(int=2)}".encode()).decode()),
        ):
            with self.subTest(field=field, index=index), self.assertRaises(ValueError):
                bad = coordination()
                bad["kvs"][index][field] = value
                owner_node(json.dumps(bad))

    def test_manual_partitions_can_lag_without_losing_ownership(self):
        execute = Mock(side_effect=[metadata(*INPUTS), *([SETTINGS] * 4), assignment(), json.dumps(coordination())])
        result = check_cohorts(execute, "broker", backfill=False)
        self.assertEqual(result["owner"], 2)
        self.assertEqual(result["assignments"], 256)
        self.assertEqual(result["cohort_stream_processor_lag"], 2)
        self.assertEqual(result["ok"], 1)
        self.assertNotIn("create", str(execute.mock_calls))

    def test_partial_offsets_outside_retention_or_another_consumer_block_readiness(self):
        text = assignment()
        for old, new in (
            ("STATE Empty", "STATE Stable"),
            ("MEMBERS 0", "MEMBERS 1"),
            ("TOTAL-LAG 2", "TOTAL-LAG 0"),
            (" 0 8 4", " 1 8 4"),
            (" 0 8 4", " 0 2 4"),
            (" 0 8 4", " 0 12 4"),
            (" 0 8 4", " 0 - 4"),
            ("cohort_stream_events 63", "other 63"),
        ):
            with self.subTest(new=new), self.assertRaises(ValueError):
                input_positions(text.replace(old, new, 1), GROUP_TOPICS)
        with self.assertRaises(ValueError):
            input_positions("", GROUP_TOPICS)

    def test_coverage_gaps_fail_health_even_when_kafka_has_caught_up(self):
        execute = Mock(return_value="2|0|1|0|0|0\n")
        self.assertEqual(
            check_backfills(execute),
            {
                "ok": 0,
                "reconciling": 2,
                "awaiting_observation": 0,
                "partial_coverage": 1,
                "blocked": 0,
                "trailing": 0,
                "trailing_due": 0,
            },
        )
        self.assertEqual(execute.call_args.args[0], "postgresql")
        self.assertIn("default_transaction_read_only=on", execute.call_args.args[3])

    def test_pending_backfill_is_healthy_during_the_ordering_delay(self):
        self.assertEqual(
            check_backfills(Mock(return_value="1|1|0|0|2|1\n")),
            {
                "ok": 1,
                "reconciling": 1,
                "awaiting_observation": 1,
                "partial_coverage": 0,
                "blocked": 0,
                "trailing": 2,
                "trailing_due": 1,
            },
        )

    def test_blocked_runs_need_attention_even_with_no_reconciling_runs(self):
        result = check_backfills(Mock(return_value="0|0|0|1|2|0"))
        self.assertEqual(result["ok"], 0)
        self.assertEqual(result["blocked"], 1)
        self.assertEqual(result["trailing"], 2)
        self.assertEqual(result["trailing_due"], 0)

    def test_rejects_invalid_reconciliation_results(self):
        for output in (
            "",
            "1|0",
            "1|2|0|0|0|0",
            "1|0|2|0|0|0",
            "0|-1|0|0|0|0",
            "1|0|-1|0|0|0",
            "0|0|0|-1|0|0",
            "0|0|0|0|1|2",
            "0|0|0|0|1|-1",
            "1|0|0|0|0|0\n2|0|0|0|0|0",
        ):
            with self.subTest(output=output), self.assertRaises(ValueError):
                check_backfills(Mock(return_value=output))

    def test_only_opted_in_hosts_require_readiness_and_expiry(self):
        services = node()
        self.assertFalse(ClusterChecks([], services).cohorts_enabled)
        services["seaweedfs"]["environment"] = {"COHORT_CHECKPOINT_ACCESS_KEY_ID": "test-key"}
        cluster = ClusterChecks([], services)
        self.assertEqual(cluster.storage_ttls["/buckets/posthog-cohorts/"], "4d")
        self.assertTrue(cluster.cohorts_enabled)

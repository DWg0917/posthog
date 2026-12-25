import json
import tempfile
import subprocess
from pathlib import Path
from uuid import uuid4

import unittest
from unittest.mock import patch

from tools.self_managed_deploy.cluster_lab import DEFAULT_SUBNET, lab_cluster, lab_compose
from tools.self_managed_deploy.cluster_probe import (
    PARTITIONS,
    PROBE_TEAM_ID,
    ROWS,
    Lab,
    check_readers,
    check_replicas,
    check_writers,
    make_batch,
)
from tools.self_managed_deploy.env_config import write_endpoints


class ReplicationTest(unittest.TestCase):
    def _lab(self) -> Lab:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        cluster = lab_cluster(DEFAULT_SUBNET)
        endpoints = directory / "endpoints.json"
        write_endpoints(cluster, "example.com", endpoints, [])
        config = lab_compose(cluster, json.loads(endpoints.read_text()))
        (directory / "compose.json").write_text(json.dumps(config))
        return Lab(directory, "posthog-cluster-lab", False)

    def test_write_log_only_accepts_new_parts_from_the_lead_replica_or_its_replacement(self):
        def part(shard, number, writer):
            return {"shard": shard, "name": f"log-{number}", "origin": f"source replica: node-{writer}"}

        old = [part("01", 1, 2)]
        current = [part("01", 2, 1), part("02", 1, 4)]
        self.assertEqual(check_writers(old, old + current, set()), {"01": {"node-1"}, "02": {"node-4"}})
        replacement = [part("01", 3, 3), part("01", 4, 2), current[1]]
        self.assertEqual(check_writers(old, replacement, {"node-1"})["01"], {"node-2", "node-3"})
        paired = [part("01", 3, 2), part("02", 2, 6)]
        self.assertEqual(check_writers(old, paired, {"node-1", "node-4"}), {"01": {"node-2"}, "02": {"node-6"}})
        with self.assertRaises(RuntimeError):
            check_writers(old, paired, {"node-1", "node-4", "node-6"})
        for entries, stopped in (
            (old, None),
            (old + current[:1], None),
            (current, "node-1"),
            (replacement, None),
            ([*current, part("02", 2, 3)], None),
            ([*current, part("03", 1, 7)], None),
            ([*current, dict(current[1], origin="unknown")], None),
        ):
            with self.subTest(entries=entries, stopped=stopped), self.assertRaises(RuntimeError):
                check_writers(old, entries, {stopped} if stopped else set())

    def test_distributed_reads_use_one_secondary_per_shard_and_return_the_full_batch(self):
        expected = {"a": "alpha", "b": "beta", "c": "gamma"}
        a = {"shard": "01", "replica": "node-3", "id": "a", "person": "alpha"}
        b = {"shard": "02", "replica": "node-5", "id": "b", "person": "beta"}
        c = dict(b, id="c", person="gamma")
        self.assertTrue(check_readers([a, b, c], expected))
        for invalid in (
            [dict(a, replica="node-1"), b, c],
            [a, b, dict(c, replica="node-6")],
            [dict(a, shard="02", replica="node-5"), b, c],
            [a, b, c, c],
            [a, b],
            [a, b, dict(c, person="other")],
        ):
            with self.subTest(invalid=invalid):
                self.assertFalse(check_readers(invalid, expected))

    def test_routing_uses_every_surviving_coordinator(self):
        lab = self._lab()
        run = uuid4()
        with (
            patch.object(lab, "query", return_value=[]) as query,
            patch("tools.self_managed_deploy.cluster_probe.check_writers", return_value={}) as writers,
            patch("tools.self_managed_deploy.cluster_probe.check_readers", return_value=True),
        ):
            for offline, live in (({"node-4"}, [1, 2, 3, 5, 6]), ({"node-1", "node-4"}, [2, 3, 5, 6])):
                with self.subTest(offline=offline):
                    query.reset_mock()
                    writers.reset_mock()
                    lab.verify_routing(run, {}, [], offline)
                    writers.assert_called_once_with([], [], offline)
                    self.assertEqual([call.kwargs["coordinator"] for call in query.call_args_list[1:]], live)

    def test_health_waits_for_an_unhealthy_cluster_without_hiding_command_failures(self):
        lab = self._lab()
        unhealthy = '{"is_healthy":false,"nodes_down":[2]}'
        for code, output in [
            (10, unhealthy),
            (1, unhealthy),
            (10, "bad output"),
            (10, '{"is_healthy":true}'),
            (10, ""),
        ]:
            error = subprocess.CalledProcessError(code, ["rpk"], output=output)
            with self.subTest(code=code, output=output), patch.object(lab, "kafka", side_effect=error):
                if code == 10 and output == unhealthy:
                    self.assertFalse(lab.healthy())
                else:
                    with self.assertRaises(subprocess.CalledProcessError):
                        lab.healthy()

    def test_requires_three_distinct_brokers_when_the_health_check_succeeds(self):
        lab = self._lab()
        with patch.object(lab, "kafka", return_value='{"is_healthy":true,"all_nodes":[0,1,1]}'):
            self.assertFalse(lab.healthy())

    def test_waits_for_cached_errors_on_every_coordinator_before_the_next_outage(self):
        lab = self._lab()
        rows = [
            {
                "shard": f"{i // 3 + 1:02}",
                "replica": f"node-{i + 1}",
                "routes": "6",
                "recovering": "0",
                "delay_seconds": 0,
            }
            for i in range(6)
        ]
        recovering = [*rows[:-1], dict(rows[-1], recovering="1", delay_seconds=15)]
        with (
            patch.object(lab, "query", side_effect=[recovering, rows]) as queries,
            patch("tools.self_managed_deploy.cluster_probe.time.sleep") as sleep,
        ):
            lab.wait_for_routes()
            sleep.assert_called_once_with(15)
            self.assertEqual(queries.call_count, 2)
        for incomplete in (rows[:-1], [*rows[:-1], rows[0]], [*rows[:-1], dict(rows[-1], routes=5)]):
            with (
                self.subTest(rows=incomplete),
                patch.object(lab, "query", return_value=incomplete),
                self.assertRaises(RuntimeError),
            ):
                lab.wait_for_routes()
        with (
            patch.object(lab, "query", return_value=recovering),
            patch("tools.self_managed_deploy.cluster_probe.time.monotonic", side_effect=[0, 661]),
            self.assertRaises(TimeoutError),
        ):
            lab.wait_for_routes()

    def test_supplies_a_unique_keyed_event_for_every_partition(self):
        run = uuid4()
        batch, expected = make_batch(run)
        records = [line.split(":", 1) for line in batch.splitlines()]
        self.assertEqual({int(p) for p, _ in records}, set(range(PARTITIONS)))
        self.assertEqual(len(expected), ROWS)
        self.assertEqual(len(records), ROWS)
        for _, value in records:
            event = json.loads(value)
            self.assertEqual(event["event"], f"cluster_probe_{run.hex}")
            self.assertEqual(expected[event["uuid"]], event["distinct_id"])
            self.assertNotEqual(PROBE_TEAM_ID, 1)
            self.assertEqual(event["team_id"], PROBE_TEAM_ID)
            self.assertEqual(event["project_id"], PROBE_TEAM_ID)

    def test_rejects_missing_or_duplicate_copies_and_wrong_identity(self):
        rows = [
            {"shard": shard, "replica": f"{shard}-{i}", "id": shard, "person": f"person-{shard}"}
            for shard in ("a", "b")
            for i in range(3)
        ]
        expected = {"a": "person-a", "b": "person-b"}
        self.assertTrue(check_replicas(rows, expected))
        for invalid in (
            rows[:-1],
            [*rows, rows[0]],
            rows[:3] * 2,
            [dict(row, person="other") for row in rows],
            rows + [dict(row, shard="b", replica="b-0") for row in rows[:1]],
        ):
            with self.subTest(rows=invalid):
                self.assertFalse(check_replicas(invalid, expected))

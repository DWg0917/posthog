import json
import time
import tempfile
from pathlib import Path

import unittest
from unittest.mock import patch

from tools.self_managed_deploy.cluster_health import SIGNAL_TOPICS, ClusterChecks
from tools.self_managed_deploy.cluster_lab import DEFAULT_SUBNET, format_kafka, lab_cluster, lab_compose
from tools.self_managed_deploy.cluster_probe import Lab
from tools.self_managed_deploy.data_host_probe import data_services
from tools.self_managed_deploy.data_services import render_data_node_compose
from tools.self_managed_deploy.env_config import write_endpoints
from tools.self_managed_deploy.kraft import KRAFT_SERVICES, validate_identity
from tools.self_managed_deploy.kraft_health import _partitions, _quorum
from tools.self_managed_deploy.operations import run_operation
from tools.self_managed_deploy.topology import render_topology_plan


class KafkaLabTest(unittest.TestCase):
    def setUp(self) -> None:
        self.cluster = {**lab_cluster(DEFAULT_SUBNET), "kafka_backend": "apache"}
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        target = self.directory / "endpoints.json"
        write_endpoints(self.cluster, "example.com", target, [])
        self.endpoints = json.loads(target.read_text())
        self.identity = self.endpoints["kafka_kraft"]

    def test_matching_identity_and_isolated_processes_on_the_three_data_hosts(self):
        bootstrap = set()
        for node in self.cluster["nodes"]:
            cfg = render_data_node_compose(self.cluster, node["name"], self.endpoints)
            self.assertNotIn("redpanda", cfg["services"])
            self.assertNotIn("redpanda-data", cfg["volumes"])
            self.assertTrue(set(KRAFT_SERVICES) <= cfg["services"].keys())
            for role, port in (("broker", 9092), ("controller", 9093)):
                service = "kafka-" + role
                server = cfg["services"][service]
                self.assertEqual(server["command"], ["start"])
                self.assertEqual(server["volumes"], [service + "-data:/var/lib/kafka/data"])
                self.assertEqual(server["environment"]["CLUSTER_ID"], self.identity["cluster_id"])
                settings = dict(line.split("=", 1) for line in cfg["configs"][service]["content"].splitlines())
                self.assertEqual(settings["process.roles"], role)
                self.assertEqual(settings["listeners"], f"{role.upper()}://{node['address']}:{port}")
                self.assertEqual(settings["min.insync.replicas"], "2")
                self.assertEqual(settings["default.replication.factor"], "3")
                if role == "controller":
                    self.assertEqual(
                        server["environment"]["DIRECTORY_ID"], self.identity["directory_ids"][node["name"]]
                    )
                    bootstrap.add(server["environment"]["INITIAL_CONTROLLERS"])
                else:
                    self.assertEqual(settings["listeners"], settings["advertised.listeners"])
        self.assertEqual(len(bootstrap), 1)
        self.assertEqual(len(bootstrap.pop().split(",")), 3)
        extra = render_data_node_compose(self.cluster, "node-4", self.endpoints)
        self.assertFalse(set(KRAFT_SERVICES) & extra["services"].keys())
        plan = render_topology_plan("lb", self.cluster)
        firewall = plan["firewall"]
        self.assertIn(9093, firewall["data_node_mesh"]["ports"])
        self.assertNotIn(33145, firewall["data_node_mesh"]["ports"])
        self.assertNotIn(9093, firewall["application_to_data"]["ports"])
        self.assertEqual(set(plan["data_node_compose_services"]), set(cfg["services"]))

    def test_rejects_other_engines_and_missing_malformed_or_reused_directory_ids(self):
        with self.assertRaisesRegex(ValueError, "kafka_backend"):
            validate_identity({**self.cluster, "kafka_backend": "redpanda"}, self.endpoints)
        with self.assertRaisesRegex(ValueError, "kafka_backend"):
            validate_identity({**self.cluster, "kafka_backend": "unknown"}, self.endpoints)
        with self.assertRaisesRegex(ValueError, "init-config"):
            validate_identity(self.cluster, {})
        directories = self.identity["directory_ids"]
        for invalid in (
            None,
            {},
            {"node-1": directories["node-1"]},
            {**directories, "node-1": directories["node-2"]},
            {**directories, "node-3": "not-valid"},
            {**directories, "node-2": "A" * 22},
        ):
            with self.subTest(directories=invalid), self.assertRaises(ValueError):
                validate_identity(self.cluster, {"kafka_kraft": {**self.identity, "directory_ids": invalid}})

    def test_format_command_is_scoped_to_new_kafka_storage(self):
        path = self.directory / "compose.json"
        services = {key: {} for key in KRAFT_SERVICES}
        with patch("tools.self_managed_deploy.operations.subprocess.run") as command:
            self.assertEqual(run_operation("kafka-format", path), 2)
            command.assert_not_called()
            command.return_value.stdout = json.dumps({"services": {"redpanda": {}}})
            self.assertEqual(run_operation("kafka-format", path, confirm=True), 2)
            self.assertEqual(command.call_count, 1)
            command.reset_mock()
            command.return_value.stdout = json.dumps({"services": services})
            self.assertEqual(run_operation("kafka-format", path, confirm=True), 0)
            self.assertEqual(
                [call.args[0][-2:] for call in command.call_args_list[1:]],
                [["kafka-controller", "format"], ["kafka-broker", "format"]],
            )

    def test_lab_uses_fresh_volumes_and_stops_the_expected_fault_domain(self):
        cfg = lab_compose(self.cluster, self.endpoints, with_state=True)
        services = cfg["services"]
        (self.directory / "compose.json").write_text(json.dumps(cfg))
        lab = Lab(self.directory, "posthog-cluster-lab8", False)
        self.assertEqual(lab.faults(), ("kafka-broker-1", "active-controller", "clickhouse-1", "clickhouse-4"))
        with patch.object(lab, "compose") as run:
            format_kafka(lab, services)
            self.assertEqual(run.call_count, 7)
            for command in run.call_args_list[1:]:
                self.assertEqual(command.args[-1], "format")
                self.assertTrue(command.args[-2].startswith(("kafka-controller-", "kafka-broker-")))
            run.return_value = "LeaderId: 1002\nLeaderEpoch: 24\n"
            self.assertEqual(lab.controller_leader(), (2, 24))
        outage = data_services(cfg, 2, paired_shard=True)
        self.assertTrue({name + "-2" for name in KRAFT_SERVICES} <= set(outage))
        self.assertNotIn("kafka-controller-1", outage)
        for key in ("kafka-client-2", "kafka-controller-1"):
            broken = {k: v for k, v in services.items() if k != key}
            with self.subTest(service=key), self.assertRaises(ValueError):
                ClusterChecks([], broken, suffix=key[-2:], configs=cfg["configs"])

    def test_fault_drills_reject_mixed_missing_and_misplaced_kafka_processes(self):
        cfg = lab_compose(self.cluster, self.endpoints)
        for name in ("kafka-controller-1", "kafka-broker-1", "kafka-client-3", "redpanda-2", "kafka-broker-4"):
            services = {**cfg["services"]}
            if name in services:
                del services[name]
            else:
                services[name] = {"network_mode": "service:node-2"}
            (self.directory / "compose.json").write_text(json.dumps({**cfg, "services": services}))
            with self.subTest(service=name), self.assertRaisesRegex(ValueError, "one complete Kafka backend"):
                Lab(self.directory, "posthog-cluster-lab8", False)
        cfg["services"]["kafka-broker-2"]["network_mode"] = "service:node-1"
        (self.directory / "compose.json").write_text(json.dumps(cfg))
        with self.assertRaisesRegex(ValueError, "one complete Kafka backend"):
            Lab(self.directory, "posthog-cluster-lab8", False)

    def test_health_requires_matching_voters_brokers_and_topic_configs(self):
        node = render_data_node_compose(self.cluster, "node-1", self.endpoints)
        checks = ClusterChecks([], node["services"], configs=node["configs"])
        now = int(time.time() * 1000)
        cluster_id = self.identity["cluster_id"]
        dirs = self.identity["directory_ids"]
        info = {
            "cluster_name": cluster_id,
            "brokers": [{"id": host["id"], "host": host["address"], "port": 9092} for host in self.cluster["nodes"]],
        }
        quorum = "NodeId DirectoryId LogEndOffset Lag LastFetchTimestamp LastCaughtUpTimestamp Status\n"
        for n in range(1, 4):
            quorum += f"100{n} {dirs[f'node-{n}']} 74 0 {now} {now} {'Leader' if n == 1 else 'Follower'}\n"
        quorum += f"3 observer 74 0 {now} {now} Observer\n"
        topic_counts = {"clickhouse_events_json": 6, "personhog_updates": 1, **dict.fromkeys(SIGNAL_TOPICS, 6)}
        report = ""
        for name, count in topic_counts.items():
            report += f"Topic: {name}\tPartitionCount: {count}\tReplicationFactor: 3\tConfigs: min.insync.replicas=2,retention.ms=3600000\n"
            for number in range(count):
                report += f"\tTopic: {name}\tPartition: {number}\tLeader: 2\tReplicas: 1,2,3\tIsr: 2,1,3\n"
        with patch.object(checks, "execute", side_effect=[json.dumps(info), quorum, report]) as execute:
            metrics = checks.kafka()
            self.assertEqual(metrics["ok"], 1)
            self.assertEqual(metrics["partitions"], sum(topic_counts.values()))
            self.assertEqual(metrics["controllers"], 3)
            self.assertEqual(execute.call_args_list[0].args[0], "kafka-client")
        for reason, meta, status, topics in (
            ("broker_identity_errors", {**info, "cluster_name": "another"}, quorum, report),
            ("broker_identity_errors", {**info, "brokers": info["brokers"][:2]}, quorum, report),
            ("controller_identity_errors", info, quorum.replace(dirs["node-1"], "other"), report),
            ("controller_leaders", info, quorum.replace("Follower", "Leader", 1), report),
            ("stale_controllers", info, quorum.replace(f"{now} Follower", "0 Follower", 1), report),
            ("non_triplicated_topics", info, quorum, report.replace("Replicas: 1,2,3", "Replicas: 1,2", 1)),
            ("leaderless", info, quorum, report.replace("Leader: 2", "Leader: none", 1)),
            ("under_replicated", info, quorum, report.replace("Isr: 2,1,3", "Isr: 1,2", 1)),
            ("unsafe_topics", info, quorum, report.replace("min.insync.replicas=2", "min.insync.replicas=1", 1)),
        ):
            with (
                self.subTest(reason=reason),
                patch.object(checks, "execute", side_effect=[json.dumps(meta), status, topics]),
            ):
                metrics = checks.kafka()
                self.assertEqual(metrics["ok"], 0)
                self.assertGreater(metrics[reason], 0)
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            _partitions(report.rsplit("\n", 2)[0], {1, 2, 3})
        with self.assertRaisesRegex(ValueError, "Unexpected"):
            _quorum(quorum.replace("1002 ", "1001 "), {}, now)

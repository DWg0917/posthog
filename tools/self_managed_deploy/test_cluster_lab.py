import json
import tempfile
import subprocess
from copy import deepcopy
from pathlib import Path
from xml.etree import ElementTree as ET

import unittest
from unittest.mock import Mock, call, patch

from tools.self_managed_deploy.cluster_lab import DEFAULT_SUBNET, lab_cluster, lab_compose, start_base, start_temporal
from tools.self_managed_deploy.cluster_probe import EVENT_TOPIC, PARTITIONS, Lab
from tools.self_managed_deploy.compose_config import bound_container_logs
from tools.self_managed_deploy.data_host_probe import DataHostProbe, data_services
from tools.self_managed_deploy.env_config import write_endpoints


class ClusterLabTests(unittest.TestCase):
    def test_base_start_includes_all_stage_routers_without_temporary_or_initialization_services(self):
        cluster = lab_cluster(DEFAULT_SUBNET)
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "endpoints.json"
            write_endpoints(cluster, "lab.example.com", target, [])
            services = lab_compose(cluster, json.loads(target.read_text()), with_state=True)["services"]
        lab = Mock(spec=Lab)
        start_base(lab, services)
        lab.compose.assert_called_once()
        lab.require_stage_routers.assert_called_once_with()
        args = lab.compose.call_args.args
        self.assertEqual(args[:6], ("up", "--detach", "--no-build", "--pull", "never", "--no-recreate"))
        self.assertIn("--wait", args)
        expected = {
            name
            for name, service in services.items()
            if not service.get("profiles") and not name.startswith("node-") and name not in {"db", "redis7"}
        }
        self.assertEqual(set(args[args.index("--wait-timeout") + 2 :]), expected)
        for n in range(1, 7):
            self.assertIn(f"clickhouse-stage-router-{n}", args)
        lab.reset_mock()
        services["clickhouse-stage-router-6"]["network_mode"] = "service:node-1"
        with self.assertRaisesRegex(ValueError, "clickhouse-stage-router-6"):
            start_base(lab, services)
        lab.compose.assert_not_called()

    def test_export_preflight_requires_one_healthy_router_per_replica(self):
        lab = Lab.__new__(Lab)
        rows = [f"clickhouse-stage-router-{n} running healthy" for n in range(6, 0, -1)]
        lab.compose = Mock(return_value="\n".join(rows))
        lab.require_stage_routers()
        for invalid in (rows[1:], rows + rows[:1], [*rows[:-1], "clickhouse-stage-router-1 running unhealthy"]):
            lab.compose.return_value = "\n".join(invalid)
            with self.subTest(rows=invalid), self.assertRaisesRegex(RuntimeError, "staging router"):
                lab.require_stage_routers()

    def test_first_temporal_server_becomes_healthy_before_peers_and_namespace(self):
        lab = Mock(spec=Lab)
        start_temporal(lab)
        up = (
            "--profile",
            "temporal",
            "up",
            "--detach",
            "--no-build",
            "--pull",
            "never",
            "--no-recreate",
            "--no-deps",
            "--wait",
            "--wait-timeout",
            "240",
        )
        self.assertEqual(
            lab.compose.call_args_list,
            [
                call(*up, "temporal-1", timeout=270),
                call(*up, "temporal-2", "temporal-3", timeout=270),
                call(
                    "--profile",
                    "init",
                    "run",
                    "--rm",
                    "--no-deps",
                    "-T",
                    "--pull",
                    "never",
                    "temporal-namespace-setup-1",
                    timeout=180,
                ),
            ],
        )

    def test_temporal_initialization_stops_on_unhealthy_server(self):
        for failure in (1, 2):
            with self.subTest(failure=failure):
                lab = Mock(spec=Lab)
                lab.compose.side_effect = [""] * (failure - 1) + [subprocess.CalledProcessError(1, ["docker"])]
                with self.assertRaises(subprocess.CalledProcessError):
                    start_temporal(lab)
                self.assertEqual(lab.compose.call_count, failure)

    def test_bounds_logs_for_generated_services_without_overriding_a_configured_driver(self):
        services = {
            "generated": {},
            "inherited": {"logging": {"driver": "json-file", "options": {"max-size": "50m"}}},
            "external": {"logging": {"driver": "syslog", "options": {"tag": "existing"}}},
        }
        bound_container_logs({"services": services})
        self.assertEqual(
            services["generated"]["logging"], {"driver": "json-file", "options": {"max-size": "10m", "max-file": "3"}}
        )
        self.assertEqual(services["inherited"]["logging"]["options"], {"max-size": "50m", "max-file": "3"})
        self.assertEqual(services["external"]["logging"], {"driver": "syslog", "options": {"tag": "existing"}})

    def test_no_host_endpoints_and_one_network_namespace_per_logical_host(self):
        cluster = lab_cluster(DEFAULT_SUBNET)
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "endpoints.json"
            write_endpoints(cluster, "example.com", target, [])
            endpoints = json.loads(target.read_text())
            config = lab_compose(cluster, endpoints)
            self.assertNotEqual(endpoints["clickhouse_snuffle_password"], endpoints["clickhouse_password"])
            for i in range(1, 7):
                reader = ET.fromstring(config["configs"][f"node-{i}-clickhouse-snuffle"]["content"])
                self.assertEqual(
                    [e.text for e in reader.findall("./users/self_managed_snuffle/networks/ip")],
                    ["172.27.241.222", "172.27.241.223"],
                )
            del endpoints["shard_logs_and_traces"]
            legacy = lab_compose(cluster, endpoints)
            self.assertEqual(
                legacy["services"]["migrator"]["environment"]["SELF_MANAGED_SHARD_LOGS_AND_TRACES"], "false"
            )
        self.assertTrue(config["networks"]["default"]["internal"])
        services = config["services"]
        for service in services.values():
            self.assertFalse(service.get("ports"))
            self.assertNotEqual(service.get("network_mode"), "host")
            self.assertFalse(service.get("privileged"))
            self.assertEqual(service["logging"]["options"]["max-file"], "3")
        for i in range(1, 7):
            with self.subTest(node=i):
                hosts = ("clickhouse", "zookeeper", "redpanda") if i < 4 else ("clickhouse",)
                for role in hosts:
                    service = services[f"{role}-{i}"]
                    self.assertEqual(service["network_mode"], f"service:node-{i}")
                    for volume in service["volumes"]:
                        if isinstance(volume, str):
                            self.assertIn(volume.split(":")[0], config["volumes"])
                        else:
                            self.assertTrue(volume["read_only"])
                    for mount in service.get("configs", []):
                        self.assertIn(mount["source"], config["configs"])
        self.assertEqual(services["kafka-init"]["environment"]["KAFKA_EVENT_PARTITIONS"], "6")
        self.assertEqual(services["migrator"]["environment"]["SELF_MANAGED_CLICKHOUSE_CLUSTER"], "true")
        self.assertEqual(services["migrator"]["environment"]["SELF_MANAGED_EVENTS_SINGLE_WRITE"], "true")
        self.assertEqual(services["migrator"]["environment"]["SELF_MANAGED_SHARD_LOGS_AND_TRACES"], "true")

    def test_outage_selects_only_an_intact_data_node_and_never_runs_bootstrap_jobs(self):
        cluster = lab_cluster(DEFAULT_SUBNET)
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "endpoints.json"
            write_endpoints(cluster, "example.com", target, [])
            config = lab_compose(cluster, json.loads(target.read_text()), with_state=True)
        for n in (1, 2, 3):
            services = data_services(config, n)
            self.assertEqual(
                set(data_services(config, n, paired_shard=True)),
                {*services, f"clickhouse-{n + 3}", f"clickhouse-stage-router-{n + 3}"},
            )
            self.assertIn(f"temporal-{n}", services)
            for svc in ("seaweedfs", "temporal"):
                self.assertEqual(
                    config["services"][f"{svc}-{n}"]["depends_on"],
                    {f"seaweedfs-postgres-router-{n}": {"condition": "service_healthy"}},
                )
            self.assertIn(f"postgresql-{n}", services)
            for cache in ("redis", "flags-redis", "valkey"):
                self.assertEqual(
                    config["services"][f"{cache}-{n}"]["depends_on"],
                    {f"{cache}-sentinel-{n}": {"condition": "service_healthy"}},
                )
            self.assertNotIn(f"node-{n}", services)
            self.assertTrue(all(name.endswith(f"-{n}") for name in services))
            self.assertFalse(any("setup" in name or "init" in name for name in services))
        with self.assertRaises(ValueError):
            data_services(config, 4)
        config["services"]["clickhouse-stage-router-4"]["network_mode"] = "service:node-5"
        for n in (1, 2):
            with self.subTest(n=n), self.assertRaises(ValueError):
                data_services(config, n, paired_shard=True)
        config["services"]["postgresql-2"]["network_mode"] = "service:node-1"
        for n in (1, 2):
            with self.assertRaises(ValueError):
                data_services(config, n)

    @patch("tools.self_managed_deploy.data_host_probe.subprocess.check_output")
    def test_data_outage_cannot_hide_a_restarted_or_replaced_app_container(self, inspect):
        probe = DataHostProbe.__new__(DataHostProbe)
        probe.app = Mock(first={"web"}, docker=["docker"])
        probe.app.compose.return_value = "a\nb\nc\n"
        baseline = "web running a 2 before\nsecond-web running b 0 before\nlab-lb running c 0 before\n"
        inspect.return_value = baseline
        snapshot = probe.app_processes()
        inspect.return_value = "\n".join(reversed(baseline.splitlines()))
        probe.check_processes(snapshot)
        for replacement in ("running a 3 before", "running a 2 later", "running d 0 before", "restarting a 3 later"):
            inspect.return_value = baseline.replace("running a 2 before", replacement)
            with self.subTest(replacement=replacement), self.assertRaisesRegex(RuntimeError, "web"):
                probe.check_processes(snapshot)
        probe.app.compose.return_value = "a\nb\n"
        with self.assertRaisesRegex(RuntimeError, "complete"):
            probe.check_processes(snapshot)

    def test_outage_requires_current_partition_leaders_and_three_assigned_replicas(self):
        probe = DataHostProbe.__new__(DataHostProbe)
        probe.lab = Mock(spec=Lab)
        metadata = [
            {
                "summary": {"name": topic},
                "partitions": [
                    {"partition": i, "leader": 0, "epoch": 4, "replicas": [0, 1, 2]} for i in range(partitions)
                ],
            }
            for topic, partitions in [("personhog_updates", 1), (EVENT_TOPIC, PARTITIONS)]
        ]
        probe.lab.kafka.return_value = json.dumps(metadata)
        probe.log_leaders()
        for name, value in [("leader", -1), ("replicas", [0, 1, 1]), ("partition", 2)]:
            with self.subTest(name=name):
                altered = deepcopy(metadata)
                altered[0]["partitions"][0][name] = value
                probe.lab.kafka.return_value = json.dumps(altered)
                with self.assertRaisesRegex(RuntimeError, "personhog_updates"):
                    probe.log_leaders()
        probe.lab.kafka.return_value = json.dumps(metadata[:1])
        with self.assertRaisesRegex(RuntimeError, "Missing Kafka"):
            probe.log_leaders()

    def test_group_queries_use_surviving_brokers_and_restore_the_full_list_after_a_failure(self):
        probe = DataHostProbe.__new__(DataHostProbe)
        probe.live = (1, 3)
        probe.lab = Mock(spec=Lab)
        probe.lab.brokers = "a:9092,b:9092,c:9092"
        probe.app = Mock()

        def describe(members):
            self.assertEqual(members, 2)
            self.assertEqual(probe.lab.brokers, "a:9092,c:9092")
            raise subprocess.CalledProcessError(1, ["rpk"])

        probe.app.groups.side_effect = describe
        with self.assertLogs(level="WARNING"):
            self.assertFalse(probe.surviving_groups())
        self.assertEqual(probe.lab.brokers, "a:9092,b:9092,c:9092")
        probe.app.groups.side_effect = None
        probe.app.groups.return_value = True
        self.assertTrue(probe.surviving_groups())
        self.assertEqual(probe.lab.brokers, "a:9092,b:9092,c:9092")

    def test_rejects_invalid_networks(self):
        for cidr in ("127.0.0.0/24", "169.254.1.0/24", "8.8.8.0/24", "172.16.0.0/16", "::/0"):
            with self.subTest(cidr=cidr), self.assertRaises(ValueError):
                lab_cluster(cidr)

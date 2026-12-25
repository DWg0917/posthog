import json
from io import StringIO
from pathlib import Path

import unittest
from unittest.mock import patch

from tools.self_managed_deploy.cli import main
from tools.self_managed_deploy.topology import render_topology_plan


class RenderTopologyPlanTest(unittest.TestCase):
    def test_plan_lists_each_state_service_on_three_data_hosts(self) -> None:
        plan = render_topology_plan("lb")

        self.assertEqual(plan["status"], "logical-plan-only")
        self.assertEqual(plan["ingress"]["target_ports"], [80])
        self.assertEqual(
            plan["ingress"]["health_check"],
            {"protocol": "HTTP", "port": 80, "path": "/_readyz?role=origin", "expected_status": 200},
        )
        self.assertEqual(
            set(plan["data_node_compose_services"]),
            {
                "clickhouse",
                "clickhouse-stage-router",
                "etcd",
                "zookeeper",
                "redpanda",
                "postgresql",
                "redis",
                "redis-sentinel",
                "flags-redis",
                "flags-redis-sentinel",
                "valkey",
                "valkey-sentinel",
                "seaweedfs-postgres-router",
                "seaweedfs",
                "temporal",
            },
        )
        self.assertEqual(plan["data_node_profiles"], ["temporal"])
        self.assertEqual(plan["data_node_init_services"], ["temporal-schema-setup", "temporal-namespace-setup"])
        self.assertEqual(
            plan["firewall"],
            {
                "public_to_load_balancer": {
                    "source": "public clients",
                    "destination": "load balancer",
                    "protocol": "TCP",
                    "ports": [443],
                    "optional_ports": [80],
                },
                "application_ingress": {
                    "source": "load balancer",
                    "destination": "app hosts",
                    "protocol": "TCP",
                    "ports": [80],
                },
                "application_peers": {
                    "source": "app hosts",
                    "destination": "app hosts",
                    "protocol": "TCP",
                    "ports": [50053],
                },
                "application_to_data": {
                    "source": "app hosts",
                    "destination": "data hosts",
                    "protocol": "TCP",
                    "ports": [2379, 5433, 6379, 6380, 6381, 7233, 8008, 8123, 8333, 9000, 9092],
                },
                "data_node_mesh": {
                    "source": "data hosts",
                    "destination": "data hosts",
                    "protocol": "TCP",
                    "ports": [
                        2181,
                        2379,
                        2380,
                        2888,
                        3888,
                        5433,
                        6379,
                        6380,
                        6381,
                        6933,
                        6934,
                        6935,
                        6939,
                        7233,
                        7234,
                        7235,
                        7243,
                        8008,
                        8084,
                        8123,
                        8333,
                        8888,
                        9000,
                        9009,
                        9092,
                        9333,
                        18084,
                        18333,
                        18888,
                        19333,
                        26379,
                        26380,
                        26381,
                        33145,
                    ],
                },
            },
        )
        self.assertEqual([node["name"] for node in plan["nodes"]], ["app-1", "app-2", "data-1", "data-2", "data-3"])
        app_nodes = [node for node in plan["nodes"] if node["role"] == "application"]
        for node in app_nodes:
            self.assertIn("clickhouse-router", node["services"]["web_and_edge"])
            self.assertIn("seaweedfs-router", node["services"]["web_and_edge"])
            self.assertIn("temporal-router", node["services"]["web_and_edge"])
            self.assertIn("etcd-router", node["services"]["web_and_edge"])
            self.assertIn("capture-standby", node["services"]["web_and_edge"])
            self.assertIn("redis-router", node["services"]["web_and_edge"])
            self.assertIn("ingestion-sessionreplay", node["services"]["event_ingestion"])
            self.assertIn("ingestion-metrics", node["services"]["event_ingestion"])
            self.assertIn("personhog-writer", node["services"]["personhog"])
            self.assertIn("temporal-django-worker", node["services"]["workers_and_products"])
            self.assertIn("flags-cache-builder", node["services"]["dedicated_consumers"])
            self.assertIn("celery-beat", node["services"]["scheduler"])

        data_nodes = [node for node in plan["nodes"] if node["role"] == "data"]
        expected_configured_services = {
            "clickhouse",
            "clickhouse-stage-router",
            "etcd",
            "zookeeper",
            "redpanda",
            "postgresql",
            "redis",
            "redis-sentinel",
            "flags-redis",
            "flags-redis-sentinel",
            "valkey",
            "valkey-sentinel",
            "seaweedfs-postgres-router",
            "seaweedfs",
            "temporal",
        }
        expected_unconfigured_services: set[str] = set()

        for node in data_nodes:
            with self.subTest(node=node["name"]):
                self.assertEqual(set(node["services"]), expected_configured_services)
                self.assertEqual(set(node["unconfigured_services"]), expected_unconfigured_services)
                self.assertEqual(node["profiles"], ["temporal"])
                self.assertEqual(
                    node["init_services"],
                    ["temporal-schema-setup", "temporal-namespace-setup"] if node["name"] == "data-1" else [],
                )

    def test_plan_matches_both_shards_and_the_supplied_network(self):
        path = Path(__file__).with_name("cluster.multi.example.json")
        with patch("sys.stdout", new_callable=StringIO) as output:
            self.assertEqual(main(["plan", "--ingress", "lb", "--cluster", str(path)]), 0)
        hosts = {node["name"]: node for node in json.loads(output.getvalue())["nodes"]}
        self.assertEqual(len(hosts), 8)
        self.assertEqual(hosts["app-2"]["address"], "10.20.0.22")
        self.assertIn("ingestion-analytics-main-consumer", hosts["app-1"]["services"]["event_ingestion"])
        self.assertEqual(hosts["ch-4"]["services"], ["clickhouse", "clickhouse-stage-router"])
        self.assertEqual(hosts["ch-4"]["preferred_for"], "writes")
        self.assertEqual(hosts["ch-5"]["preferred_for"], "reads")
        self.assertEqual(hosts["ch-6"]["clickhouse_shard"], "02")
        self.assertEqual(hosts["data-1"]["clickhouse_shard"], "01")
        for name in ("data-1", "data-2", "data-3"):
            self.assertIn("kafka-controller", hosts[name]["services"])
            self.assertIn("kafka-broker", hosts[name]["services"])
            self.assertNotIn("redpanda", hosts[name]["services"])
        self.assertNotIn("kafka-broker", hosts["ch-4"]["services"])
        cluster = json.loads(path.read_text())
        cluster["app_addresses"]["app-1"] = hosts["ch-6"]["address"]
        with self.assertRaisesRegex(ValueError, "separate"):
            render_topology_plan("lb", cluster)

    def test_direct_mode_explains_that_dns_alone_does_not_provide_health_failover(self) -> None:
        plan = render_topology_plan("direct")

        self.assertIn("DNS", plan["ingress"]["availability_note"])
        self.assertIn("health", plan["ingress"]["availability_note"])
        self.assertEqual(plan["ingress"]["target_ports"], [80, 443])
        self.assertEqual(plan["firewall"]["application_ingress"]["source"], "public clients")
        self.assertNotIn("public_to_load_balancer", plan["firewall"])

    def test_cli_prints_the_plan_without_calling_docker(self) -> None:
        output = StringIO()
        with patch("tools.self_managed_deploy.cli.subprocess.run") as run, patch("sys.stdout", output):
            result = main(["plan", "--ingress", "lb"])

        self.assertEqual(result, 0)
        run.assert_not_called()
        self.assertEqual(json.loads(output.getvalue())["status"], "logical-plan-only")


if __name__ == "__main__":
    unittest.main()

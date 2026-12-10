import json
import shutil
import tempfile
from pathlib import Path
from xml.etree import ElementTree

import unittest
from unittest.mock import patch

from tools.overseas_deploy import render


class DeploymentRenderTest(unittest.TestCase):
    def setUp(self):
        self.topology = render.Topology(json.loads((Path(__file__).parent / "topology.example.json").read_text()))
        self.output = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.output)

    def test_clickhouse_keeps_replicas_on_different_disks_and_distinct_published_ports(self):
        compose = render.clickhouse(self.topology, self.output)
        services = compose["services"]
        for name, port in self.topology.native_ports.items():
            self.assertEqual(services[name]["ports"], [f"10.20.0.12:{port}:9440"])
            data = next(volume for volume in services[name]["volumes"] if volume["target"] == "/var/lib/clickhouse")
            self.assertFalse(data["bind"]["create_host_path"])
        self.assertEqual(
            {services[name]["mem_limit"] for name in self.topology.native_ports},
            {8 * 1024**3},
        )
        for name in self.topology.native_ports:
            conf = ElementTree.parse(self.output / f"{name}.xml")
            cluster = conf.findall(".//remote_servers/posthog/shard")
            self.assertEqual([len(shard.findall("replica")) for shard in cluster], [2, 2])
            for shard in cluster:
                self.assertEqual(shard.findtext("internal_replication"), "true")
                paths = [self.topology.data_path(replica.findtext("host")) for replica in shard.findall("replica")]
                self.assertEqual(len({path.parent for path in paths}), 2)
            self.assertEqual(len(conf.findall(".//remote_servers/posthog_single_shard/shard")), 1)
            self.assertEqual(conf.findtext("interserver_http_host"), name)

    def test_app_reuses_local_capture_route_and_waits_for_remote_cluster_migrations(self):
        source = {
            "services": {
                "clickhouse": {"environment": {"CLICKHOUSE_APP_PASSWORD": "deployment-password"}},
                "zookeeper": {},
                "kafka": {},
                "db": {},
                "web": {
                    "image": "posthog:build",
                    "environment": {"CLICKHOUSE_APP_PASSWORD": "hobby-default"},
                    "depends_on": {"db": {}, "clickhouse": {}},
                },
                "plugins": {
                    "image": "posthog-node:build",
                    "environment": {"CYCLOTRON_NODE_DATABASE_URL": "postgres://fixture@db/posthog"},
                },
                "capture": {"environment": {"CAPTURE_V1_SINK_MSK_KAFKA_HOSTS": "kafka:9092"}},
                "proxy": {
                    "environment": {
                        "CADDYFILE": "path /batch; reverse_proxy capture:3000",
                        "TEMPORAL_UI_DOMAIN": "disabled.invalid",
                        "CADDY_EXTRA_CONFIG": (
                            "{$$TEMPORAL_UI_DOMAIN} {\n    reverse_proxy temporal-ui:8080\n}\n"
                            "{$$KAFKA_UI_DOMAIN} {\n    reverse_proxy kafka_ui:8080\n}\n"
                        ),
                    },
                },
                "kafka-init": {"command": ["-c", "rpk topic list --brokers kafka:9092"], "depends_on": {"kafka": {}}},
            }
        }
        services = render.application(self.topology, source, "fixture")["services"]
        self.assertTrue({"clickhouse", "kafka"}.isdisjoint(services))
        self.assertEqual(services["capture"]["environment"]["CAPTURE_V1_SINK_MSK_KAFKA_HOSTS"], "10.20.0.11:9092")
        self.assertEqual(services["web"]["environment"]["CLICKHOUSE_APP_PASSWORD"], "deployment-password")
        proxy_env = services["proxy"]["environment"]
        self.assertIn("capture:3000", proxy_env["CADDYFILE"])
        self.assertNotIn("TEMPORAL_UI_DOMAIN", proxy_env["CADDY_EXTRA_CONFIG"])
        self.assertIn("KAFKA_UI_DOMAIN", proxy_env["CADDY_EXTRA_CONFIG"])
        self.assertEqual(services["capture"]["depends_on"]["migrate"]["condition"], "service_completed_successfully")
        self.assertEqual(
            json.loads(services["migrate"]["environment"]["CLICKHOUSE_HOST_MAP"])["ch-s1-r1"],
            ["ch-s1-r1.internal", 19441],
        )
        self.assertIn("10.20.0.11:9092", services["kafka-init"]["command"][-1])
        self.assertEqual(
            services["migrate-cyclotron"]["environment"]["CYCLOTRON_NODE_DATABASE_URL"],
            services["plugins"]["environment"]["CYCLOTRON_NODE_DATABASE_URL"],
        )
        self.assertEqual(
            services["migrate"]["depends_on"]["migrate-cyclotron"]["condition"],
            "service_completed_successfully",
        )

    def test_kafka_uses_the_vpc_address_for_listener_metadata(self):
        service = render.kafka(self.topology)["services"]["kafka"]
        self.assertIn("10.20.0.11:9092:9092", service["ports"])
        self.assertIn("--advertise-kafka-addr=internal://10.20.0.11:9092", service["command"])
        self.assertIn("--set=redpanda.log_retention_ms=21600000", service["command"])

    def test_disk_check_rejects_writes_when_mount_is_missing(self):
        self.topology.disk_a = self.output
        with self.assertRaisesRegex(ValueError, "Mount the ClickHouse data disk"):
            render.check_disks(self.topology)

    def test_kafka_disk_requires_a_mount_unless_test_system_disk_is_enabled(self):
        root = self.output.resolve()
        disk = root / "redpanda"
        self.topology.kafka_data = disk
        with self.assertRaisesRegex(ValueError, "Mount the Kafka data disk"):
            render.prepare_kafka_disk(self.topology)
        self.assertFalse(disk.exists())

        with patch.object(render, "KAFKA_SYSTEM_DISK_ROOT", root):
            self.topology.kafka_allow_system_disk = True
            self.assertEqual(render.prepare_kafka_disk(self.topology), disk)
            self.assertTrue(disk.is_dir())
            self.assertEqual(render.prepare_kafka_disk(self.topology), disk)

            self.topology.kafka_data = root
            with self.assertRaisesRegex(ValueError, "dedicated subdirectory"):
                render.prepare_kafka_disk(self.topology)

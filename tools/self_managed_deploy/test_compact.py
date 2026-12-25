import json
import tempfile
from pathlib import Path
from xml.etree import ElementTree as ET

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy import test_config_release
from tools.self_managed_deploy.app_lab import compact_balancer
from tools.self_managed_deploy.compact import (
    LAYOUT_LABEL,
    check_existing_volumes,
    check_node_address,
    check_storage_mounts,
    host_layout,
)
from tools.self_managed_deploy.compact_health import CompactChecks
from tools.self_managed_deploy.compact_lab import (
    bootstrap,
    check_shutdown,
    fresh_projects,
    lab_config,
    lab_data,
    stop_lab,
)
from tools.self_managed_deploy.compact_probe import (
    PRIMARIES,
    CompactProbe,
    check_processor_recovery,
    check_sdk_routes,
    copies_match,
    kafka_transition,
    pending_offsets,
    queued_for_clickhouse,
)
from tools.self_managed_deploy.compact_routes import EXCLUDED, REPLICA_TABLES, ROUTES, check_tables
from tools.self_managed_deploy.data_services import render_data_node_compose
from tools.self_managed_deploy.env_config import write_endpoints
from tools.self_managed_deploy.ingress import origin_status
from tools.self_managed_deploy.operations import run_operation
from tools.self_managed_deploy.renderer import render_multihost_compose
from tools.self_managed_deploy.restore_probe import CH_LABELS, COMPACT_LABELS, _check_labels
from tools.self_managed_deploy.topology import render_topology_plan


def cluster_config(**overrides):
    return json.loads(Path(__file__).with_name("cluster.compact.example.json").read_bytes()) | overrides


def endpoints_for(cluster):
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "endpoints.json"
        write_endpoints(cluster, "pilot.example.com", path, ["10.20.0.30/32"])
        return json.loads(path.read_bytes())


class CompactTest(unittest.TestCase):
    def test_plan_has_distinct_physical_roles_and_separate_health_checks(self):
        for replicas in (1, 2):
            cluster = cluster_config(clickhouse_addresses=cluster_config()["clickhouse_addresses"][:replicas])
            plan = render_topology_plan("lb", cluster)
            nodes = {item["name"]: item for item in plan["nodes"]}
            self.assertEqual(len(nodes), 4 + replicas)
            self.assertEqual(len({item["address"] for item in nodes.values()}), 4 + replicas)
            self.assertIn("kafka-broker", nodes["kafka"]["services"])
            self.assertNotIn("clickhouse", nodes["kafka"]["services"])
            self.assertIn("postgresql", nodes["infra"]["services"])
            self.assertNotIn("kafka-broker", nodes["ch-1"]["services"])
            self.assertEqual(plan["ingress"]["health_check"]["path"], "/_readyz?role=web")
            self.assertEqual(plan["ingress"]["capture_health_check"]["path"], "/_capture_readyz")
            routing = plan["ingress"]["routing"]
            self.assertIn("/i/v1/analytics/events", routing["capture_paths"])
            self.assertIn("/i/v0/ai/*", routing["web_overrides"])
            self.assertEqual(routing["targets_per_pool"], ["10.20.0.21:80", "10.20.0.22:80"])
            self.assertEqual(plan["kafka"]["hosts"], 1)
            self.assertEqual(plan["clickhouse"]["replicas_per_shard"], replicas)
            self.assertEqual(
                set(plan["single_points_of_failure"]), {"kafka", "infra"} | ({"ch-1"} if replicas == 1 else set())
            )

    def test_tencent_paths_use_exact_and_longest_prefix_matching(self):
        rules = render_topology_plan("lb-source", cluster_config())["ingress"]["routing"]["tencent_clb_paths"]
        paths = {path: pool for pool, group in rules.items() for path in group}
        self.assertEqual(len(paths), 13)
        self.assertFalse(any("*" in path for path in paths))
        for pool, samples in {
            "capture": (
                "/e",
                "/e/",
                "/batch",
                "/batch/",
                "/capture",
                "/capture/",
                "/i/v0",
                "/i/v0/e",
                "/i/v0/aio",
                "/i/v1/analytics/events",
                "/i/v1/analytics/events/",
            ),
            "web": (
                "/",
                "/events",
                "/export",
                "/batch_exports",
                "/capture-ai",
                "/i/v0/ai",
                "/i/v0/ai/events",
                "/i/v1/analytics/events/extra",
                "/_capture_readyz",
                "/project/1/home",
            ),
        }.items():
            for path in samples:
                with self.subTest(path=path):
                    match = (
                        "=" + path if "=" + path in paths else max((p for p in paths if path.startswith(p)), key=len)
                    )
                    self.assertEqual(paths[match], pool)

    def test_placement_is_opt_in_and_cannot_share_hosts(self):
        for change in (
            {"layout": "typo"},
            {"nodes": []},
            {"kafka_backend": "redpanda"},
            {"kafka_address": "10.20.0.13"},
            {"kafka_address": "10.20.0.21"},
            {"infrastructure_address": "127.0.0.1"},
            {"kafka_brokers": True},
            {"kafka_brokers": 2},
            {"clickhouse_addresses": []},
            {"clickhouse_addresses": ["10.20.0.11"]},
            {"clickhouse_addresses": ["10.20.0.12", "10.20.0.12"]},
            {"storage_roots": {"kafka": "/mnt/../etc"}},
            {"client_cidrs": ["10.50.0.0/16"]},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                render_topology_plan("lb", cluster_config(**change))

    def test_single_and_triple_broker_layouts(self):
        for count in (1, 3):
            cluster = cluster_config(kafka_brokers=count)
            endpoints = endpoints_for(cluster)
            config = render_data_node_compose(cluster, "kafka", endpoints)
            self.assertEqual(len(config["services"]), count * 2 + 1)
            self.assertEqual(len(config["volumes"]), count * 2)
            self.assertEqual(len({v["driver_opts"]["device"] for v in config["volumes"].values()}), count * 2)
            brokers = [f"10.20.0.12:{9092 + i * 2}" for i in range(count)]
            self.assertEqual(endpoints["kafka_hosts"].split(","), brokers)
            for i, broker in enumerate(brokers):
                suffix = f"-{i + 1}" if i else ""
                controllers = {name for name in config["services"] if name.startswith("kafka-controller")}
                self.assertEqual(len(controllers), count)
                self.assertEqual(
                    config["services"]["kafka-broker" + suffix]["depends_on"],
                    {name: {"condition": "service_started"} for name in controllers},
                )
                self.assertNotIn("depends_on", config["services"]["kafka-controller" + suffix])
                content = config["configs"]["kafka-broker" + suffix]["content"]
                self.assertIn(f"advertised.listeners=BROKER://{broker}\n", content)
                self.assertIn(f"offsets.topic.replication.factor={count}\n", content)
                self.assertIn(f"min.insync.replicas={min(count, 2)}\n", content)
                self.assertIn(
                    f"CONTROLLER://10.20.0.12:{9093 + 2 * i}", config["configs"]["kafka-controller" + suffix]["content"]
                )

    def test_database_and_object_storage_stop_before_their_dependencies(self):
        cluster = cluster_config()
        endpoints = endpoints_for(cluster)
        services = render_data_node_compose(cluster, "infra", endpoints)["services"]
        self.assertEqual(services["postgresql"]["stop_signal"], "SIGTERM")
        self.assertEqual(services["postgresql"]["stop_grace_period"], "90s")
        self.assertEqual(services["seaweedfs"]["stop_grace_period"], "75s")
        for dependent, backend in (
            ("seaweedfs", "seaweedfs-postgres-router"),
            ("temporal", "seaweedfs-postgres-router"),
            ("seaweedfs-postgres-router", "postgresql"),
            ("postgresql", "etcd"),
        ):
            self.assertIn(backend, services[dependent]["depends_on"])
        self.assertTrue(render_data_node_compose(cluster, "kafka", endpoints)["services"]["kafka-client"]["init"])

    def test_cluster_endpoint_drift_blocks_rendering(self):
        cluster = cluster_config()
        endpoints = endpoints_for(cluster)
        for key in (
            "kafka_hosts",
            "clickhouse_hosts",
            "redis_hosts",
            "postgres_hosts",
            "etcd_endpoints",
            "temporal_hosts",
        ):
            with self.subTest(key=key), self.assertRaises(ValueError):
                render_data_node_compose(cluster, "infra", endpoints | {key: "10.20.0.30:1234"})

    def test_infra_has_single_writer_settings_and_independent_cache_processes(self):
        cluster = cluster_config()
        config = render_data_node_compose(cluster, "infra", endpoints_for(cluster))
        services = config["services"]
        self.assertNotIn("clickhouse", services)
        self.assertNotIn("redpanda", services)
        patroni = json.loads(config["configs"]["postgresql-patroni"]["content"])
        self.assertFalse(patroni["bootstrap"]["dcs"]["synchronous_mode_strict"])
        self.assertFalse(patroni["bootstrap"]["dcs"]["synchronous_mode"])
        self.assertEqual(patroni["etcd3"]["hosts"], ["10.20.0.11:2379", "10.20.0.21:2379", "10.20.0.22:2379"])
        self.assertEqual(services["seaweedfs"]["environment"]["POSTHOG_WEED_REPLICATION"], "000")
        for name in ("redis", "flags-redis", "valkey"):
            self.assertNotIn(name + "-sentinel", services)
            self.assertNotIn("depends_on", services[name])
            self.assertIn("appendonly yes", services[name]["command"][0])
            self.assertNotIn(services[name]["environment"]["REDIS_PASSWORD"], services[name]["command"][0])
        for name, v in config["volumes"].items():
            self.assertEqual(v["driver_opts"]["device"], "/mnt/infra/" + name)

    def test_single_server_health_does_not_wait_for_a_nonexistent_election(self):
        from tools.self_managed_deploy.compose_config import postgres_router
        from tools.self_managed_deploy.renderer import _render_redis_router_config

        single = [
            postgres_router(["10.0.0.1:5433"], local=False),
            _render_redis_router_config("10.0.0.1:6379", "redis://redis:6379", compact=True),
        ]
        for config in single:
            self.assertNotIn("inspect-delay", config)
            self.assertNotIn("lua.await-primary", config)
            self.assertIn("tcp-request connection reject unless", config)
        multi = postgres_router([f"10.0.0.{i}:5433" for i in range(1, 4)], local=True)
        self.assertIn("lua.await-primary", multi)
        self.assertIn("tcp-request content reject unless", multi)

    def test_clickhouse_write_and_read_routes_use_separate_hosts(self):
        cluster = cluster_config(extra_clickhouse_shards=[["10.20.0.15", "10.20.0.16"]])
        endpoints = endpoints_for(cluster)
        config = render_data_node_compose(cluster, "ch-4", endpoints)
        self.assertEqual(set(config["services"]), {"clickhouse", "clickhouse-stage-router"})
        self.assertEqual(config["services"]["clickhouse"]["stop_grace_period"], "120s")
        self.assertEqual(config["services"]["clickhouse-stage-router"]["stop_grace_period"], "45s")
        self.assertIn("clickhouse-stage-router", config["services"]["clickhouse"]["depends_on"])
        main = ET.fromstring(config["configs"]["clickhouse-main"]["content"])
        xml = ET.fromstring(config["configs"]["clickhouse-default"]["content"])
        self.assertEqual(xml.findtext("./macros/shard"), "02")
        self.assertEqual(xml.findtext("./macros/replica"), "ch-4")
        self.assertEqual(
            [host.text for host in main.findall("./zookeeper/node/host")], ["10.20.0.11", "10.20.0.21", "10.20.0.22"]
        )
        for group, expected in (("posthog_writable", ["1", "2"]), ("posthog", ["2", "1"])):
            self.assertEqual(
                [e.text for e in xml.findall(f"./remote_servers/{group}/shard/replica/priority")], expected * 2
            )
        self.assertIn("10.20.0.11:8333", config["configs"]["clickhouse-stage-haproxy"]["content"])

    def test_compact_acknowledgements_match_the_selected_failure_budget(self):
        for policy, value in (("one", "1"), ("majority", "auto")):
            cluster = cluster_config(clickhouse_write_ack=policy)
            config = render_data_node_compose(cluster, "ch-1", endpoints_for(cluster))
            users = ET.fromstring(config["configs"]["clickhouse-users"]["content"])
            self.assertEqual(users.findtext("./profiles/default/insert_quorum"), value)
        with self.assertRaises(ValueError):
            endpoints_for(cluster_config(clickhouse_write_ack="none"))

    def test_docker_discovery_applies_only_to_the_shared_analytics_pool(self) -> None:
        fixture = test_config_release.ConfigurationReleaseTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        base = fixture.resolve.return_value
        base["services"]["capture"] = {"image": "capture", "environment": {"CAPTURE_MODE": "events"}}
        base["services"]["proxy"]["environment"]["CADDYFILE"] += "    reverse_proxy capture:3000\n"
        base["services"]["ingestion-analytics-processor"] = {
            "image": "posthog-node",
            "command": ["node", "nodejs/dist/index.js"],
            "environment": {"INGESTION_PIPELINE": "analytics"},
        }
        for lane in ("analytics-main", "analytics-historical", "analytics-overflow", "heatmaps"):
            base["services"][f"ingestion-{lane}-consumer"] = {
                "image": "ingestion-consumer",
                "environment": {"WORKER_ADDRESSES": f"http://ingestion-{lane.split('-')[0]}-processor:6738"},
            }
        endpoints = endpoints_for(cluster_config())
        static = render_multihost_compose(base, endpoints, "lb")
        self.assertNotIn(
            "WORKER_DISCOVERY_MODE", static["services"]["ingestion-analytics-main-consumer"]["environment"]
        )
        enabled = endpoints | {"analytics_worker_discovery": "docker-dns"}
        for node in ("app-1", "app-2"):
            services = render_multihost_compose(base, enabled, "lb", node)["services"]
            self.assertEqual(services["ingestion-heatmaps-consumer"], static["services"]["ingestion-heatmaps-consumer"])
            for lane in ("main", "historical", "overflow"):
                env = services[f"ingestion-analytics-{lane}-consumer"]["environment"]
                self.assertEqual(env["WORKER_DISCOVERY_MODE"], "docker-dns")
                self.assertEqual(env["WORKER_SERVICE_NAME"], "ingestion-analytics-processor")
                self.assertEqual(env["WORKER_PORT"], "6738")
                self.assertNotIn("WORKER_ADDRESSES", env)
        base["services"]["ingestion-analytics-processor"]["ports"] = ["6738:6738"]
        with self.assertRaisesRegex(ValueError, "host ports"):
            render_multihost_compose(base, enabled, "lb")

    def test_app_has_local_standby_two_checks_and_three_coordinators(self):
        fixture = test_config_release.ConfigurationReleaseTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        base = fixture.resolve.return_value
        base["services"]["capture"] = {"image": "capture", "environment": {"CAPTURE_MODE": "events"}}
        base["services"]["proxy"]["environment"]["CADDYFILE"] += "    reverse_proxy capture:3000\n"
        for worker in ("property-defs-rs", "property-defs-ai"):
            base["services"][worker] = {
                "image": "private-posthog-property-defs-rs:local",
                "environment": {"KAFKA_HOSTS": "kafka:9092"},
            }
        base["services"]["ingestion-analytics-processor"] = {
            "image": "posthog-node",
            "command": ["node", "nodejs/dist/index.js"],
            "environment": {"DATABASE_URL": "postgres://db/posthog"},
        }
        base["services"]["plugins"]["command"] = ["node", "nodejs/dist/index.js"]
        base["services"]["plugins"]["environment"]["DATABASE_URL"] = "postgres://db/posthog"
        base["services"]["recording-api"]["command"] = ["custom"]
        base["services"]["recording-api"]["environment"]["DATABASE_URL"] = "postgres://db/posthog"
        for replicas, brokers in ((1, 1), (2, 3)):
            cluster = cluster_config(
                kafka_brokers=brokers, clickhouse_addresses=cluster_config()["clickhouse_addresses"][:replicas]
            )
            endpoints = endpoints_for(cluster)
            for mode in ("lb", "lb-source"):
                configured = endpoints if mode == "lb" else endpoints | {"trusted_proxy_cidrs": []}
                for node in ("app-1", "app-2"):
                    app = render_multihost_compose(base, configured, mode, node)
                    services = app["services"]
                    for worker in ("property-defs-rs", "property-defs-ai"):
                        entrypoint = services[worker]["entrypoint"]
                        self.assertEqual(entrypoint[:2], ["/bin/bash", "-ec"])
                        self.assertEqual(entrypoint[2].count("/dev/tcp/10.20.0.12/"), brokers)
                        self.assertEqual(entrypoint[2].count(" || "), brokers - 1)
                        self.assertIn('exec /usr/local/bin/property-defs-rs "$$@"', entrypoint[2])
                    command = services["ingestion-analytics-processor"]["command"]
                    self.assertEqual(command[:2], ["/bin/sh", "-ec"])
                    self.assertEqual(services["plugins"]["command"], command)
                    self.assertEqual(services["workflow-subscription-matcher"]["command"], command)
                    self.assertEqual(services["recording-api"]["command"], ["custom"])
                    self.assertIn("process.env.DATABASE_URL", command[2])
                    self.assertNotIn(configured["postgres_url"], command[2])
                    self.assertIn("sleep 3", command[2])
                    self.assertTrue(command[2].endswith("exec node nodejs/dist/index.js"))
                    self.assertIn("etcd", services)
                    self.assertIn("zookeeper", services)
                    self.assertTrue(services["snuffle"]["init"])
                    self.assertNotIn("min_slaves_good_slaves", app["configs"]["redis-haproxy"]["content"])
                    routes = services["proxy"]["environment"]["CADDYFILE"]
                    self.assertIn("handle /_capture_readyz", routes)
                    self.assertEqual(routes.count("lb_retry_match method POST"), 1)
                    self.assertEqual(routes.count("lb_retry_match method OPTIONS"), 1)
                    self.assertEqual(routes.count("request_buffers"), 1)
                    self.assertIn("path /i/v1/analytics/events /i/v1/analytics/events/", routes)
                    self.assertIn("header PostHog-Attempt 1", routes)
                    self.assertIn("PostHog-Request-Id ^", routes)
                    self.assertIn("Content-Length ^[1-9][0-9]{0,4}$", routes)
                    self.assertIn("not header Incremental *", routes)
                    self.assertIn("request_buffers 100000", routes)
                    if mode == "lb":
                        self.assertLess(routes.index("handle @outsideIngress"), routes.index("handle @retryableV1"))
                    self.assertLess(routes.index("handle @retryableV1"), routes.index("lb_retry_match method OPTIONS"))
                    self.assertIn(
                        "header_up X-Forwarded-Host pilot.example.com",
                        routes.split("handle @retryableV1")[1].split("lb_retry_match method OPTIONS")[0],
                    )
                    self.assertIn("reverse_proxy capture:3000 capture-standby:3000", routes)
                    self.assertEqual(services["proxy"]["ports"], [f"{cluster['app_addresses'][node]}:80:80"])
                    check_node_address(app, addresses={cluster["app_addresses"][node]})
                    with self.assertRaisesRegex(ValueError, "private address"):
                        check_node_address(app, addresses=set(cluster["app_addresses"].values()))
                    if node == "app-1":
                        settings = services["kafka-init"]["environment"]
                        self.assertEqual(settings["KAFKA_TOPIC_REPLICATION_FACTOR"], str(brokers))
                        self.assertEqual(settings["KAFKA_EVENT_PARTITIONS"], "6")
                        self.assertEqual(settings["KAFKA_MANAGED_TOPICS"], "1")
                    else:
                        self.assertNotIn("kafka-init", services)
            for value in (0, "true", None):
                with self.assertRaisesRegex(ValueError, "capture_v1_retry"):
                    render_multihost_compose(base, endpoints | {"capture_v1_retry": value}, "lb")
            self.assertTrue(endpoints.pop("capture_v1_retry"))
            for configured in (endpoints, endpoints | {"capture_v1_retry": False}):
                app = render_multihost_compose(base, configured, "lb", "app-1")
                route = app["services"]["proxy"]["environment"]["CADDYFILE"]
                self.assertNotIn("lb_retry_match method POST", route)
                self.assertNotIn("request_buffers", route)
                self.assertIn("lb_retry_match method OPTIONS", route)
            with self.assertRaises(ValueError):
                render_multihost_compose(base, endpoints | {"redis_hosts": "10.20.0.34:6379"}, "lb")

    def test_shutdown_checks_detect_missing_containers_and_forced_exits(self):
        for line in ("", "one exited 137", "one running 0", "one exited 0\none exited 0", "two exited 0"):
            for application in (True, False):
                with self.subTest(line=line, app=application), self.assertRaises(RuntimeError):
                    check_shutdown(line, {"one"}, application=application)
        with self.assertRaises(RuntimeError):
            check_shutdown("one exited 2", {"one"})
        with self.assertLogs(level="WARNING"):
            check_shutdown("one exited 2", {"one"}, application=True)

    def test_lab_shutdown_keeps_coordination_until_data_stops(self):
        with (
            patch("tools.self_managed_deploy.compact_runtime.CompactApp") as lookup,
            patch("tools.self_managed_deploy.compact_lab.subprocess.run") as run,
        ):
            app = lookup.return_value
            app.first = {"app-vpc", "etcd", "zookeeper", "capture", "worker"}
            app.compose.side_effect = [
                "",
                "",
                "app-vpc\nsecond-app-vpc\netcd\nsecond-etcd\nzookeeper\nsecond-zookeeper",
                "",
                "\n".join(f"{prefix}{name} exited 0" for name in app.first for prefix in ("", "second-"))
                + "\nlab-lb exited 0",
            ]
            app.lab.compose.side_effect = [
                "kafka-broker\nclickhouse-1\nclickhouse-stage-router-1\netcd",
                "a" * 64,
                "",
                "",
                "",
                "",
                "",
                "",
                "kafka-broker exited 143\nclickhouse-1 exited 0\nclickhouse-stage-router-1 exited 0\netcd exited 0",
            ]
            stop_lab(Path("test"), "posthog-cluster-lab1")
            self.assertEqual(app.compose.call_args_list[0].args, ("stop", "lab-lb"))
            self.assertEqual(
                set(app.compose.call_args_list[1].args[1:]), {"worker", "capture", "second-worker", "second-capture"}
            )
            self.assertEqual(app.lab.compose.call_args_list[2].args, ("stop", "-t", "120", "clickhouse-1"))
            self.assertEqual(app.lab.compose.call_args_list[3].args[-1], "clickhouse-stage-router-1")
            self.assertEqual(app.lab.compose.call_args_list[4].args, ("stop", "kafka-broker"))
            self.assertIn("seaweedfs", app.lab.compose.call_args_list[5].args)
            self.assertEqual(
                run.call_args.args[0], ["docker", "stop", "--signal", "SIGTERM", "--timeout", "90", "a" * 64]
            )
            self.assertEqual(app.compose.call_args_list[-2].args, ("stop",))

    def test_lab_shutdown_refuses_to_continue_if_an_application_is_still_running(self):
        with patch("tools.self_managed_deploy.compact_runtime.CompactApp") as lookup:
            app = lookup.return_value
            app.first = {"app-vpc", "etcd", "zookeeper", "capture"}
            app.compose.side_effect = [
                "",
                "",
                "app-vpc\nsecond-app-vpc\netcd\nsecond-etcd\nzookeeper\nsecond-zookeeper\ncapture",
            ]
            app.lab.compose.side_effect = ["kafka-broker\nclickhouse-1\nclickhouse-stage-router-1", "b" * 64]
            with self.assertRaisesRegex(RuntimeError, "remaining application"):
                stop_lab(Path("test"), "posthog-cluster-lab1")
            self.assertEqual(app.lab.compose.call_count, 2)

    def test_lab_does_not_bind_live_storage_or_publish_listeners(self):
        for count in (1, 3):
            cluster = lab_config("10.44.0.0/24", count, 2)
            lab = lab_data(cluster, endpoints_for(cluster), "posthog-cluster-lab11")
            self.assertTrue(lab["networks"]["default"]["internal"])
            self.assertTrue(lab["services"]["host-kafka"]["init"])
            for number in (1, 2):
                service = lab["services"][f"clickhouse-{number}"]
                self.assertEqual(set(service["depends_on"]), {f"clickhouse-stage-router-{number}"})
            self.assertTrue(all(not v for v in lab["volumes"].values()))
            for service in lab["services"].values():
                self.assertFalse(service.get("ports"))
                self.assertNotEqual(service.get("network_mode"), "host")
                for mount in service.get("volumes", []):
                    if isinstance(mount, dict):
                        self.assertTrue(mount["read_only"])

    def test_role_health_requires_live_cohort_settings_not_preallocated_keys(self):
        cluster = cluster_config()
        endpoints = endpoints_for(cluster)
        for changes, mode in (
            ({}, "off"),
            ({"realtime_cohort_teams": "*"}, "stream"),
            ({"realtime_cohort_teams": "*", "realtime_cohort_mode": "serve"}, "backfill"),
        ):
            for node in ("kafka", "infra", "ch-1"):
                with self.subTest(mode=mode, node=node):
                    config = render_data_node_compose(cluster, node, endpoints | changes)
                    self.assertEqual(config["name"], "posthog-compact-" + node)
                    active = {k: v for k, v in config["services"].items() if v.get("profiles") != ["init"]}
                    role, placement = host_layout(active)
                    checks = CompactChecks(["docker", "compose"], active, config.get("configs", {}), role, placement)
                    with patch.object(checks, "run_probes", side_effect=lambda items: items):
                        probes = checks.collect()
                    if role == "clickhouse":
                        self.assertEqual(set(probes), {"clickhouse"})
                        continue
                    self.assertEqual("realtime_cohorts" in probes, mode != "off")
                    self.assertEqual(bool(checks.cohort_hosts), mode == "backfill")
                    if role == "infra":
                        self.assertEqual("/buckets/posthog-cohorts/" in checks.storage_ttls, mode != "off")
                        self.assertIn("postgresql", probes)
                        self.assertNotIn("kafka", probes)
                    else:
                        self.assertIn("kafka", probes)
                        self.assertNotIn("postgresql", probes)

    def test_multiple_ips_cannot_assign_kafka_and_clickhouse_to_the_same_host(self):
        cluster = cluster_config()
        endpoints = endpoints_for(cluster)
        for node, ip in (("kafka", "10.20.0.12"), ("ch-1", "10.20.0.13"), ("infra", "10.20.0.11")):
            config = render_data_node_compose(cluster, node, endpoints)
            check_node_address(config, addresses={ip, "10.30.0.77"})
            for invalid in (set(), {"10.20.0.21"}, {ip, "10.20.0.14"}, {"10.20.0.12", "10.20.0.13"}):
                with self.subTest(node=node, local=invalid), self.assertRaisesRegex(ValueError, "private address"):
                    check_node_address(config, addresses=invalid)
            with self.assertRaisesRegex(ValueError, "role"):
                check_node_address(config | {"name": "posthog-compact-app-1"}, addresses={ip})
            with self.assertRaisesRegex(ValueError, "project"):
                check_node_address(config | {"name": "custom"}, addresses={ip})

    def test_mounted_disk_required_before_creating_or_using_volume_paths(self):
        cluster = cluster_config()
        config = render_data_node_compose(cluster, "kafka", endpoints_for(cluster))
        root = Path("/mnt/kafka")
        with patch.object(Path, "is_mount", return_value=False), patch.object(Path, "mkdir") as mkdir:
            with self.assertRaisesRegex(ValueError, "Mount"):
                check_storage_mounts(config, prepare=True)
            mkdir.assert_not_called()
        with tempfile.TemporaryDirectory() as temp:
            disk = Path(temp).resolve()
            path = type(root)
            true_stat = path.stat

            def stat(file, *args, **kwargs):
                if file == Path("/"):
                    return Mock(st_dev=-1)
                return true_stat(file, *args, **kwargs)

            role, placement = host_layout(config["services"])
            placement.roots[role] = str(disk)
            for name, volume in config["volumes"].items():
                volume["driver_opts"]["device"] = str(disk / name)
            with (
                patch("tools.self_managed_deploy.compact.host_layout", return_value=(role, placement)),
                patch("tools.self_managed_deploy.compact.subprocess.check_output", return_value=""),
                patch.object(path, "is_mount", return_value=True),
                patch.object(path, "stat", stat),
            ):
                with self.assertRaisesRegex(ValueError, "Prepare"):
                    check_storage_mounts(config)
                check_storage_mounts(config, prepare=True)
                (disk / "kafka-broker-data" / "test").write_text("preserved")
                check_storage_mounts(config, prepare=True)
                self.assertEqual((disk / "kafka-broker-data" / "test").read_text(), "preserved")
                config["volumes"]["kafka-broker-data"]["driver_opts"]["device"] = "/tmp/wrong"
                with self.assertRaisesRegex(ValueError, "mapping"):
                    check_storage_mounts(config, prepare=True)

    def test_existing_bind_sources_and_volume_owners_must_match_before_startup(self):
        cluster = cluster_config()
        config = render_data_node_compose(cluster, "ch-1", endpoints_for(cluster))
        project = config["name"]
        name = f"{project}_clickhouse-data"
        definition = config["volumes"]["clickhouse-data"]
        definition["name"] = name
        volume = {
            "Name": name,
            "Driver": "local",
            "Options": definition["driver_opts"],
            "Labels": {"com.docker.compose.project": project, "com.docker.compose.volume": "clickhouse-data"},
        }
        with patch("tools.self_managed_deploy.compact.subprocess.check_output") as docker:
            docker.return_value = "unrelated"
            check_existing_volumes(config)
            with self.assertRaisesRegex(ValueError, "missing"):
                check_existing_volumes(config, require_all=True)
            with patch.object(Path, "is_dir", return_value=True):
                docker.side_effect = [name, json.dumps([volume])]
                check_existing_volumes(config, require_all=True)
                self.assertEqual(docker.call_args.args[0], ["docker", "volume", "inspect", name])
                for changed in (
                    {"Options": None},
                    {"Options": {"device": "/tmp/old"}},
                    {"Labels": {}},
                    {"Driver": "other"},
                ):
                    with self.subTest(change=changed), self.assertRaisesRegex(ValueError, "existing Docker"):
                        docker.side_effect = [name, json.dumps([volume | changed])]
                        check_existing_volumes(config)
            with (
                patch.object(Path, "is_dir", return_value=False),
                self.assertRaisesRegex(ValueError, "existing Docker"),
            ):
                docker.side_effect = [name, json.dumps([volume])]
                check_existing_volumes(config)
            definition["name"] = "other"
            with self.assertRaisesRegex(ValueError, "project-scoped"):
                check_existing_volumes(config)

    def test_independent_capture_and_web_readiness(self):
        services = {
            "web": {"environment": {"SITE_URL": "https://app.example.com"}},
            "proxy": {
                "ports": [{"host_ip": "10.1.1.2", "published": "80", "target": 80, "protocol": "tcp"}],
                "environment": {"CADDY_HOST": "http://app.example.com"},
                "labels": {LAYOUT_LABEL: "app"},
            },
            "capture": {},
            "capture-standby": {},
        }
        for capture, web in ((200, 200), (503, 200), (200, 503)):
            with (
                self.subTest(capture=capture, web=web),
                patch("tools.self_managed_deploy.ingress.http.client.HTTPConnection") as connect,
            ):
                readiness = Mock(status=web)
                readiness.read.return_value = json.dumps(
                    {"cache": True, "frontend": True, "postgres": web == 200}
                ).encode()
                connect.return_value.getresponse.side_effect = [Mock(status=capture), readiness]
                result = origin_status(services)
                self.assertEqual(result["capture"], int(capture == 200))
                self.assertEqual(result["postgres"], int(web == 200))
                self.assertEqual(result["ok"], int(capture == web == 200))
                self.assertEqual(
                    [c.args[1] for c in connect.return_value.request.call_args_list],
                    ["/_capture_readyz", "/_readyz?role=web"],
                )

    def test_balancer_drains_only_selected_origins_in_both_pools(self):
        for survivor, prefix, removed in (("app-1", "app", "second"), ("app-2", "second", "app")):
            config = compact_balancer(survivor)
            for alias in ("events", "origin"):
                self.assertIn(f"reverse_proxy {prefix}-{alias}:80", config)
                self.assertNotIn(f"{removed}-{alias}:80", config)
            self.assertIn("health_uri /_readyz?role=web", config)
            self.assertIn("health_uri /_capture_readyz", config)
        with self.assertRaises(ValueError):
            compact_balancer("unknown")

    def test_sdk_compatibility_requires_each_path_to_reach_both_primary_receivers(self):
        window = Mock(expected={}, upstreams=dict.fromkeys(PRIMARIES, 0), longest=0.0, token="test")
        pilot = window.pilot
        pilot.is_cluster_lab = True
        pilot.request.side_effect = [
            Mock(headers={"X-Lab-Capture": name}) for _ in range(8) for name in sorted(PRIMARIES)
        ]
        check_sdk_routes(window, PRIMARIES)
        self.assertEqual(len(window.expected), 20)
        self.assertEqual(pilot.request.call_count, 16)
        self.assertEqual(set(window.upstreams.values()), {8})
        pilot.request.side_effect = None
        pilot.request.return_value = Mock(headers={"X-Lab-Capture": "capture:3000"})
        with self.assertRaisesRegex(RuntimeError, "selection"):
            check_sdk_routes(window, PRIMARIES)
        pilot.is_cluster_lab = False
        with self.assertRaisesRegex(ValueError, "isolated"):
            check_sdk_routes(window, PRIMARIES)

    def test_capture_requires_exactly_one_copy_per_id_person_and_replica(self):
        expected = {"event": "one"}
        nodes = {"ch-1", "ch-2"}
        rows = [{"id": "event", "person": "one", "replica": node} for node in sorted(nodes)]
        self.assertTrue(copies_match(rows, expected, nodes))
        for invalid in (rows[:1], rows + rows[:1], [rows[0]] * 2, [rows[0], rows[1] | {"person": "wrong"}]):
            self.assertFalse(copies_match(invalid, expected, nodes))
        self.assertFalse(copies_match([], {}, nodes))

    def test_fresh_event_layout_requires_both_recent_tables_and_no_long_json_chain(self):
        hosts = {"ch-1", "ch-2"}
        tables = [
            {"replica": host, "name": table, "engine": f"Distributed('{group}', 'posthog', 'local')"}
            for host in hosts
            for table, group in ROUTES.items()
        ] + [
            {"replica": host, "name": table, "engine": "ReplicatedMergeTree() TTL timestamp + toIntervalDay(9)"}
            for host in hosts
            for table in REPLICA_TABLES
        ]
        check_tables(tables, hosts)
        for name in EXCLUDED:
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, "redundant"):
                check_tables([*tables, tables[0] | {"name": name}], hosts)
        with self.assertRaisesRegex(RuntimeError, "retention"):
            check_tables([*tables[:-1], tables[-1] | {"engine": "ReplicatedMergeTree()"}], hosts)
        with self.assertRaisesRegex(RuntimeError, "distributed"):
            check_tables([tables[0] | {"engine": "Distributed('other', 'posthog', 'local')"}, *tables[1:]], hosts)
        with self.assertRaisesRegex(RuntimeError, "missing"):
            check_tables(tables[1:], hosts)

    def test_compact_snapshots_cannot_hide_an_incomplete_legacy_shard(self):
        _check_labels(dict.fromkeys(COMPACT_LABELS | {"posthog"}))
        for invalid in (
            set(),
            CH_LABELS | COMPACT_LABELS,
            {t for t in CH_LABELS if "clickhouse-2" in t},
            set(sorted(COMPACT_LABELS)[1:]),
        ):
            with self.assertRaisesRegex(ValueError, "incomplete"):
                _check_labels(dict.fromkeys(invalid | {"posthog"}))

    def test_postgres_drill_rejects_repeated_restarts_or_replacement(self):
        before = {"first": 3, "second": 2}
        check_processor_recovery(before, {"first": 3, "second": 3})
        check_processor_recovery(before, {"first": 4, "second": 3})
        for after in ({"first": 5, "second": 2}, {"first": 2, "second": 2}, {"first": 3, "new": 0}, {"first": 3}):
            with self.subTest(after=after), self.assertRaises(RuntimeError):
                check_processor_recovery(before, after)

    def test_kafka_host_drill_reuses_identity_only_after_restart(self):
        for brokers in (1, 3):
            with self.subTest(brokers=brokers), patch("tools.self_managed_deploy.compact_probe.wait_for"):
                probe = Mock()
                probe.lab.layout.brokers = brokers
                targets = [
                    f"kafka-{role}{'' if i == 1 else f'-{i}'}"
                    for i in range(1, brokers + 1)
                    for role in ("broker", "controller")
                ]
                probe.lab.compose.side_effect = ["", "\n".join(name + " exited 143" for name in targets), ""]
                window = Mock(expected={}, token="synthetic", marker="marker")
                window.pilot.endpoint = "https://lab.example.com"

                def send(url, *, json, headers, **kwargs):
                    event_id = json["batch"][0]["uuid"]
                    response = Mock(status_code=200, headers={"Retry-After": "1"})
                    result = "retry" if headers["PostHog-Attempt"] == "1" else "ok"
                    response.json.return_value = {"results": {event_id: {"result": result}}}
                    return response

                window.pilot.client.post.side_effect = send
                CompactProbe.kafka_host_outage(probe, window)
                first, second = window.pilot.client.post.call_args_list
                self.assertEqual(first.kwargs["json"], second.kwargs["json"])
                self.assertEqual(
                    first.kwargs["headers"]["PostHog-Request-Id"], second.kwargs["headers"]["PostHog-Request-Id"]
                )
                self.assertEqual(second.kwargs["headers"]["PostHog-Attempt"], "2")
                self.assertEqual(len(window.expected), 1)
                self.assertEqual(probe.lab.compose.call_args_list[0].args, ("stop", *targets))
                self.assertIn("--no-recreate", probe.lab.compose.call_args.args)

    def test_kafka_host_drill_recovers_after_an_unexpected_response(self):
        probe = Mock()
        probe.lab.layout.brokers = 1
        probe.lab.compose.side_effect = ["", "kafka-broker exited 143\nkafka-controller exited 143", ""]
        window = Mock(token="synthetic", marker="marker")
        window.pilot.endpoint = "https://lab.example.com"
        window.pilot.client.post.return_value.status_code = 400
        with self.assertRaisesRegex(RuntimeError, "Unexpected HTTP"):
            CompactProbe.kafka_host_outage(probe, window)
        self.assertEqual(probe.lab.compose.call_args.args[0], "up")
        self.assertIn("--no-recreate", probe.lab.compose.call_args.args)

    def test_kafka_drill_requires_new_leader_and_epoch_or_two_live_replicas(self):
        lab = Mock(brokers="a:1,a:2,a:3")
        lab.controller_leader.side_effect = [(1, 3), (2, 2), (2, 3)]
        self.assertFalse(kafka_transition(lab, (1, 2)))
        self.assertFalse(kafka_transition(lab, (1, 2)))
        self.assertTrue(kafka_transition(lab, (1, 2)))
        report = (
            "Topic: events\tPartitionCount: 1\tReplicationFactor: 3\tConfigs: min.insync.replicas=2\n"
            "Topic: events\tPartition: 0\tLeader: 2\tReplicas: 1,2,3\tIsr: 3,2"
        )
        lab.compose.return_value = report
        self.assertTrue(kafka_transition(lab, None))
        for bad in ("Isr: 2", "Isr: 1,2", "Isr: 1,2,3", "Isr:"):
            lab.compose.return_value = report.replace("Isr: 3,2", bad)
            self.assertFalse(kafka_transition(lab, None))
        lab.compose.return_value = report.replace("Leader: 2", "Leader: 1")
        self.assertFalse(kafka_transition(lab, None))

    def test_raw_transaction_lag_only_exempted_with_matching_partition_offset_and_commit_record(self):
        lab = Mock(brokers="a:1")
        lab.kafka.return_value = "personhog_updates 0 41 0 42 1"
        metrics = {"personhog_writer_lag": 1, "ingestion_lag": 1}
        for bad in ("41 false 00000001", "41 true 00000000", "42 true 00000001", ""):
            lab.compose.return_value = bad
            self.assertEqual(pending_offsets(lab, metrics), {"personhog_writer": 1, "ingestion": 1})
        lab.compose.return_value = "41 true 00000001"
        self.assertEqual(pending_offsets(lab, metrics), {"ingestion": 1})
        lab.kafka.return_value = "personhog_updates 0 41 0 43 2"
        self.assertEqual(pending_offsets(lab, metrics), {"personhog_writer": 1, "ingestion": 1})
        self.assertEqual(pending_offsets(lab, {"personhog_writer_lag": 2}), {"personhog_writer": 2})

    def test_only_an_offline_consumer_with_real_backlog_counts_as_queued(self):
        lab = Mock()
        main = "GROUP group1\nSTATE Empty\nMEMBERS 0\nTOTAL-LAG 14\n"
        recent = main.replace("group1", "clickhouse_events_json_recent")
        for invalid in (
            main,
            recent,
            main + recent.replace("LAG 14", "LAG 0"),
            main + recent.replace("MEMBERS 0", "MEMBERS 1"),
        ):
            lab.kafka.return_value = invalid
            self.assertFalse(queued_for_clickhouse(lab))
        lab.kafka.return_value = main + recent
        self.assertTrue(queued_for_clickhouse(lab))
        probe = Mock()
        probe.lab.replicas = {"ch-1", "ch-2"}
        with self.assertRaisesRegex(ValueError, "single ClickHouse"):
            CompactProbe.data_outage(probe, "ch-backlog", Mock(), "test")
        probe.lab.compose.assert_not_called()

    def test_origin_failure_must_identify_only_the_selected_dependency(self):
        probe = Mock(origins={"app-1": "10.0.0.2", "app-2": "10.0.0.3"})
        for dependency in ("postgresql", "redis"):
            result = {
                "probe_error": 0,
                "http_status": 503,
                "postgres": int(dependency != "postgresql"),
                "cache": int(dependency != "redis"),
                "frontend": 1,
                "capture": 1,
            }
            with patch("tools.self_managed_deploy.compact_probe.probe_origin", return_value=result) as status:
                self.assertTrue(CompactProbe.check_origins(probe, dependency_down=dependency))
                self.assertEqual(status.call_count, 2)
                for change in ({"capture": 0}, {"frontend": 0}, {"http_status": 200}, {"postgres": 0, "cache": 0}):
                    status.return_value = result | change
                    with self.assertLogs("tools.self_managed_deploy.compact_probe", level="WARNING"):
                        self.assertFalse(CompactProbe.check_origins(probe, dependency_down=dependency))

    def test_data_services_restart_even_if_analytics_fails_on_survivor(self):
        probe = Mock()
        probe.lab.replicas = {"ch-1", "ch-2"}
        probe.lab.probe_node = 1
        probe.lab.query.side_effect = [[], [{"name": "fresh", "origin": "source replica: ch-2"}]]
        window = Mock(expected={"uid": "person"})
        with (
            patch("tools.self_managed_deploy.compact_probe.check_analytics", side_effect=ValueError("query failed")),
            patch(
                "tools.self_managed_deploy.compact_routes.query_by_id",
                return_value=[{"replica": "ch-2", "id": "uid", "person": "person"}],
            ) as query,
        ):
            with self.assertRaisesRegex(ValueError, "query failed"):
                CompactProbe.data_outage(probe, "ch-1", window, "test")
        self.assertEqual(query.call_count, 3)
        self.assertEqual(probe.lab.probe_node, 1)
        self.assertEqual(probe.lab.compose.call_args.args[0], "up")
        self.assertEqual(probe.lab.compose.call_args.args[-2:], ("clickhouse-1", "clickhouse-stage-router-1"))
        self.assertIn("--no-recreate", probe.lab.compose.call_args.args)

    def test_lab_rejects_an_existing_project_or_volume_before_startup(self):
        with patch("tools.self_managed_deploy.compact_lab.subprocess.check_output") as ls:
            for position in range(7):
                with self.subTest(position=position), self.assertRaisesRegex(ValueError, "existing|in use"):
                    ls.side_effect = [""] * position + ["posthog-app-lab9_data"]
                    fresh_projects("posthog-cluster-lab9", "posthog-app-lab9")

    def test_bootstrap_stops_before_app_startup_on_migration_failure(self):
        cluster = lab_config("10.70.1.0/24", 3, 1)
        app = {"name": "posthog-app-lab9"}
        data = lab_data(cluster, endpoints_for(cluster), "posthog-cluster-lab9")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "share").mkdir()
            (directory / "compose.json").write_text(json.dumps(data))
            geoip = directory / "GeoLite2-City.mmdb"
            geoip.write_bytes(b"sample")
            with (
                patch("tools.self_managed_deploy.compact_runtime.validate_projects", return_value=(cluster, {}, app)),
                patch("tools.self_managed_deploy.compact_lab.arp_capacity", return_value=None),
                patch("tools.self_managed_deploy.compact_lab._geoip_issue", return_value=None),
                patch("tools.self_managed_deploy.app_probe.host_services", return_value={"web"}),
                patch("tools.self_managed_deploy.compact_lab.subprocess.check_output", return_value=""),
                patch("tools.self_managed_deploy.compact_lab.subprocess.run") as run,
                patch("tools.self_managed_deploy.compact_lab.run_operation", return_value=1),
                self.assertRaisesRegex(RuntimeError, "migration"),
            ):
                bootstrap(directory, "posthog-cluster-lab9", geoip)
            commands = [c.args[0] for c in run.call_args_list]
            self.assertEqual(sum(cmd[-1] == "format" for cmd in commands), 6)
            self.assertEqual(commands[-1][-1], "temporal-namespace-setup")
            self.assertFalse(any("web" in cmd for cmd in commands))

    def test_compact_commands_stop_before_mutation_on_a_shared_host(self):
        cluster = cluster_config()
        config = render_data_node_compose(cluster, "kafka", endpoints_for(cluster))
        for action in ("kafka-format", "up", "preflight"):
            with (
                self.subTest(action=action),
                patch("tools.self_managed_deploy.compact.local_addresses", return_value={"10.20.0.12", "10.20.0.13"}),
                patch("tools.self_managed_deploy.operations.check_storage_mounts") as mounts,
                patch(
                    "tools.self_managed_deploy.operations.subprocess.run", return_value=Mock(stdout=json.dumps(config))
                ) as run,
            ):
                self.assertEqual(run_operation(action, Path("kafka.json"), confirm=True), 2)
                mounts.assert_not_called()
                run.assert_called_once()
                self.assertIn("config", run.call_args.args[0])

    def test_compact_operations_format_all_broker_volumes_and_start_only_coordinators(self):
        cluster = cluster_config(kafka_brokers=3)
        ep = endpoints_for(cluster)
        for node, action in (("kafka", "kafka-format"), ("infra", "coordination-up")):
            config = render_data_node_compose(cluster, node, ep)
            with (
                self.subTest(node=node),
                patch(
                    "tools.self_managed_deploy.compact.local_addresses",
                    return_value={cluster["kafka_address" if node == "kafka" else "infrastructure_address"]},
                ),
                patch("tools.self_managed_deploy.operations.check_storage_mounts") as mounts,
                patch("tools.self_managed_deploy.operations._missing_local_paths", return_value=[]),
                patch(
                    "tools.self_managed_deploy.operations.subprocess.run", return_value=Mock(stdout=json.dumps(config))
                ) as run,
            ):
                self.assertEqual(run_operation(action, Path(node + ".json"), confirm=True), 0)
                mounts.assert_called_once_with(config)
                commands = [item.args[0] for item in run.call_args_list[1:]]
                if node == "kafka":
                    expected = {s for s in config["services"] if s != "kafka-client"}
                    self.assertEqual({cmd[-2] for cmd in commands if cmd[-1] == "format"}, expected)
                    self.assertEqual(len(commands), 6)
                else:
                    self.assertEqual(len(commands), 1)
                    self.assertEqual(commands[0][-2:], ["etcd", "zookeeper"])
                    self.assertIn("--no-deps", commands[0])

    def test_outages_require_explicit_confirmation_before_any_request(self):
        probe = Mock()
        with self.assertRaisesRegex(ValueError, "exercise-failover"):
            CompactProbe.run(probe, "app-1", create=False, exercise=False, batches=20)
        self.assertEqual(probe.mock_calls, [])

import json
import signal
import tempfile
import subprocess
from io import StringIO
from pathlib import Path

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.build_space import run_build
from tools.self_managed_deploy.changelog import BOOTSTRAP
from tools.self_managed_deploy.compact import compact_layout
from tools.self_managed_deploy.operations import (
    _missing_local_paths,
    _report_status,
    _verify_app_runtime,
    build_targets,
    run_operation,
    storage_check,
)


class AnalyticsScalingTest(unittest.TestCase):
    def setUp(self) -> None:
        self.processor = "ingestion-analytics-processor"
        self.consumers = [f"ingestion-analytics-{lane}-consumer" for lane in ("main", "historical", "overflow")]
        self.services = {
            "web": {},
            self.processor: {"image": "node:test", "environment": {"INGESTION_PIPELINE": "analytics"}},
            **{
                name: {
                    "environment": {
                        "WORKER_DISCOVERY_MODE": "docker-dns",
                        "WORKER_SERVICE_NAME": self.processor,
                        "WORKER_PORT": "6738",
                        "INGESTION_WORKER_GRPC_PORT": "6739",
                    }
                }
                for name in self.consumers
            },
        }
        self.config = {"services": self.services}
        layout = compact_layout(json.loads(Path(__file__).with_name("cluster.compact.example.json").read_text()))
        assert layout is not None
        layout.configure_host(self.config, "app", "app-1")
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(Path, "home", return_value=self.root))
        self.enterContext(patch("subprocess.run", side_effect=self.docker))
        self.enterContext(patch("sys.stderr", new_callable=StringIO))
        self.enterContext(patch("sys.stdout", new_callable=StringIO))
        self.project = self.root / "app-1.json"
        self.target = self.root / ".local/state/posthog/posthog-compact-app-1.processors"
        self.replicas = 1
        self.changed_image = False
        self.stale_lane = ""
        self.after_scale_stale_lane = ""
        self.unready_lane = ""
        self.starts: list[list[str]] = []

    def docker(self, args: list[str] | tuple[str, ...], **kwargs: object) -> subprocess.CompletedProcess[str]:
        command = list(args)
        if command[0] == "ip":
            result = json.dumps([{"addr_info": [{"family": "inet", "scope": "global", "local": "10.20.0.21"}]}])
        elif "--hash" in command:
            result = f"{self.processor} abc"
        elif "config" in command:
            result = json.dumps(self.config)
        elif "ps" in command:
            result = "\n".join(f"node{n}" for n in range(1, self.replicas + 1))
        elif "image" in command:
            result = "new" if self.changed_image else "old"
        elif "inspect" in command:
            result = "\n".join(f"old abc running healthy 172.19.0.{n}" for n in range(1, self.replicas + 1))
        elif "exec" in command:
            lane = command[command.index("-T") + 1]
            if self.unready_lane == lane and "http://127.0.0.1:3301/_readiness" in command:
                raise subprocess.CalledProcessError(22, command)
            host = 11 if self.stale_lane == lane else 1
            result = f"ingestion_consumer_discovery_workers {self.replicas}\n" + "\n".join(
                'ingestion_consumer_worker_health_state{state="healthy",worker="http://172.19.0.' + str(n) + ':6738"} 1'
                for n in range(host, host + self.replicas)
            )
        elif "up" in command:
            self.starts.append(command)
            if "--no-deps" not in command:
                raise subprocess.CalledProcessError(1, command)
            self.replicas = int(command[command.index("--scale") + 1].split("=")[1])
            self.stale_lane = self.after_scale_stale_lane
            result = ""
        else:
            raise AssertionError(f"Unexpected command {command}")
        return subprocess.CompletedProcess(command, 0, result)

    def test_only_adds_processors_and_carries_the_verified_count_to_the_next_release(self) -> None:
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 0)
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 0)
        self.assertEqual(run_operation("scale-analytics", self.project, processors=1), 2)
        self.assertEqual(len(self.starts), 1)
        self.assertEqual(self.starts[0][-3:], ["--scale", f"{self.processor}=5", self.processor])
        self.assertIn("--no-recreate", self.starts[0])
        self.assertEqual(self.target.read_text().strip(), "5")
        self.assertEqual(run_operation("up", self.root / "next-release.json"), 1)
        self.assertEqual(self.starts[-1][-2:], ["--scale", f"{self.processor}=5"])

    def test_records_a_planned_reduction_only_after_the_survivor_is_verified(self) -> None:
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 0)
        self.replicas = 1
        self.assertEqual(run_operation("scale-analytics", self.project, processors=2), 2)
        self.assertEqual(run_operation("scale-analytics", self.project, processors=1), 0)
        self.assertEqual(self.target.read_text().strip(), "1")
        self.assertEqual(len(self.starts), 1)

    def test_mismatched_image_or_consumer_addresses_block_expansion(self) -> None:
        self.changed_image = True
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 2)
        self.changed_image = False
        self.stale_lane = self.consumers[-1]
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 2)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.starts, [])

    def test_verification_failure_keeps_existing_target_and_prevents_unintended_shrink(self) -> None:
        self.assertEqual(run_operation("scale-analytics", self.project, processors=2), 0)
        self.after_scale_stale_lane = self.consumers[1]
        with patch("time.monotonic", side_effect=[0, 0, 46]):
            self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 2)
        self.assertEqual(self.target.read_text().strip(), "2")
        self.assertEqual(run_operation("up", self.project), 2)
        self.stale_lane = ""
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 0)
        self.assertEqual(len(self.starts), 2)
        self.assertEqual(self.target.read_text().strip(), "5")

    def test_static_release_cannot_shrink_a_live_pool_when_the_target_file_is_missing(self) -> None:
        self.replicas = 3
        for consumer in self.consumers:
            self.services[consumer]["environment"] = {"WORKER_ADDRESSES": f"http://{self.processor}:6738"}

        self.assertEqual(run_operation("up", self.project), 2)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.starts, [])

    def test_scaling_refuses_an_unready_consumer_even_if_its_metrics_show_a_full_pool(self) -> None:
        self.unready_lane = self.consumers[1]
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 1)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.starts, [])

    def test_refuses_a_static_release_and_invalid_targets(self) -> None:
        self.assertEqual(run_operation("scale-analytics", self.project, processors=0), 2)
        self.assertEqual(run_operation("scale-analytics", self.project), 2)
        self.assertEqual(run_operation("up", self.project, processors=5), 2)
        self.services[self.consumers[0]]["environment"] = {"WORKER_ADDRESSES": "http://worker:6738"}
        self.assertEqual(run_operation("scale-analytics", self.project, processors=5), 2)
        self.assertEqual(self.starts, [])


class DeploymentOperationsTest(unittest.TestCase):
    def test_preflight_warns_about_arp_pressure_without_changing_the_host(self):
        for entries, warn in ((80, False), (900, True), (1000, True)):
            with (
                self.subTest(entries=entries),
                patch(
                    "tools.self_managed_deploy.operations.arp_capacity",
                    return_value={"entries": entries, "limit": 1000},
                ),
                patch("subprocess.run", return_value=Mock(stdout='{"services":{"web":{}}}', returncode=0)) as run,
                patch("sys.stderr", new_callable=StringIO) as errors,
            ):
                self.assertEqual(run_operation("preflight", Path("app.json")), 0)
                self.assertEqual("neighbor table" in errors.getvalue(), warn)
                self.assertTrue(all("config" in c.args[0] for c in run.call_args_list))

    def test_build_reserve_checks_all_disks_before_starting(self):
        with (
            patch("tools.self_managed_deploy.build_space.shutil.disk_usage") as usage,
            patch("tools.self_managed_deploy.build_space.subprocess.Popen") as launch,
        ):
            usage.side_effect = [Mock(free=30 * 1024**3), Mock(free=7 * 1024**3)]
            with self.assertRaisesRegex(ValueError, "containerd"):
                run_build(["docker", "build", "."], [Path("/docker"), Path("/containerd")], 12)
        launch.assert_not_called()

    def test_reserve_stops_only_the_running_build_on_low_space(self):
        command = ["docker", "compose", "build", "web"]
        with (
            patch("tools.self_managed_deploy.build_space.shutil.disk_usage") as usage,
            patch("tools.self_managed_deploy.build_space.subprocess.Popen") as launch,
            patch("tools.self_managed_deploy.build_space.os.killpg") as stop,
        ):
            usage.side_effect = [Mock(free=20 * 1024**3), Mock(free=11 * 1024**3)]
            process = launch.return_value.__enter__.return_value
            process.pid = 123
            process.poll.return_value = None
            process.wait.side_effect = [subprocess.TimeoutExpired(command, 1), -15]
            with self.assertRaisesRegex(ValueError, "reserve is 12"):
                run_build(command, [Path("/docker")], 12)
            launch.assert_called_once_with(command, start_new_session=True)
            stop.assert_called_once_with(123, signal.SIGTERM)

    def test_guarded_build_propagates_failure_without_stopping_a_finished_process(self):
        with (
            patch("tools.self_managed_deploy.build_space.shutil.disk_usage", return_value=Mock(free=20 * 1024**3)),
            patch("tools.self_managed_deploy.build_space.subprocess.Popen") as launch,
            patch("tools.self_managed_deploy.build_space.os.killpg") as stop,
        ):
            process = launch.return_value.__enter__.return_value
            process.wait.return_value = 17
            process.poll.return_value = 17
            with self.assertRaises(subprocess.CalledProcessError) as failed:
                run_build(["docker", "build", "."], [Path("/docker")], 12)
            self.assertEqual(failed.exception.returncode, 17)
            stop.assert_not_called()

    def test_builds_each_unique_image_once_and_refuses_conflicting_sources(self):
        common = {"image": "example:local", "build": {"context": "."}}
        services = {
            "web": common,
            "worker": common,
            "proxy": {"image": "caddy"},
            "capture": {"image": "capture:local", "build": {"context": "rust"}},
        }
        self.assertEqual(build_targets(services), ["web", "capture"])
        services["worker"] = {**common, "build": {"context": "elsewhere"}}
        with self.assertRaisesRegex(ValueError, "different sources"):
            build_targets(services)

    def test_storage_check_uses_only_private_destinations_from_the_rendered_router(self):
        def config(addresses):
            lines = [f"    server seaweedfs{i} {ip}:8333 check inter 2s" for i, ip in enumerate(addresses)]
            return {"services": {"web": {}}, "configs": {"seaweedfs-haproxy": {"content": "\n".join(lines)}}}

        with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
            for wrong in ("127.0.0.1", "1.1.1.1", "10.1.0.1", "0.0.0.0", "169.254.1.1"):
                with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                    storage_check(["docker", "compose"], config(["10.1.0.1", "10.1.0.2", wrong]))
            run.assert_not_called()
            storage_check(["docker", "compose"], config(["10.1.0.1", "10.1.0.2", "10.1.0.3"]))
            self.assertEqual(
                run.call_args.args[0][-6:], ["--reader", "10.1.0.1", "--reader", "10.1.0.2", "--reader", "10.1.0.3"]
            )
            self.assertIn("def check_bucket(", run.call_args.kwargs["input"])

    def test_preflight_identifies_missing_incomplete_and_inaccessible_geoip_database(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "GeoLite2-City.mmdb"
            mount = {"type": "bind", "source": str(source), "target": "/share/GeoLite2-City.mmdb"}
            config = {"services": {"feature-flags": {"volumes": [mount]}}}
            self.assertEqual(_missing_local_paths(config), [("feature-flags", str(source))])
            source.write_bytes(b"truncated")
            source.chmod(0o644)
            self.assertIn("incomplete", _missing_local_paths(config)[0][1])
            source.write_bytes(b"\xab\xcd\xefMaxMind.com")
            source.chmod(0o600)
            self.assertIn("unprivileged", _missing_local_paths(config)[0][1])
            source.chmod(0o644)
            self.assertEqual(_missing_local_paths(config), [])

    def test_status_reports_running_and_healthy_services(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            stdout = StringIO()
            with (
                patch("tools.self_managed_deploy.operations.subprocess.run") as run,
                patch("sys.stdout", stdout),
            ):
                run.side_effect = [
                    subprocess.CompletedProcess([], 0, json.dumps({"services": {"web": {}}}), ""),
                    subprocess.CompletedProcess([], 0, '{"Service":"web","State":"running","Health":"healthy"}\n', ""),
                ]
                result = run_operation("status", compose_file)

        self.assertEqual(result, 0)
        self.assertIn("web: running (healthy)", stdout.getvalue())
        self.assertEqual(run.call_args_list[-1].args[0][-4:], ["ps", "--all", "--format", "json"])

    def test_status_checks_the_running_cohort_writer_without_printing_connection_errors(self) -> None:
        services = {"plugins": {"environment": {"COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED": "true"}}}
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            for code, output, expected in ((0, "ready", 0), (0, "", 1), (1, "ready", 1)):
                with (
                    self.subTest(code=code, output=output),
                    patch("tools.self_managed_deploy.operations.subprocess.run") as run,
                    patch("sys.stdout", StringIO()) as stdout,
                    patch("sys.stderr", StringIO()) as stderr,
                ):
                    run.side_effect = [
                        subprocess.CompletedProcess([], 0, json.dumps({"services": services}), ""),
                        subprocess.CompletedProcess([], 0, '{"Service":"plugins","State":"running"}', ""),
                        subprocess.CompletedProcess([], code, output, "sensitive connection error"),
                    ]
                    self.assertEqual(run_operation("status", compose_file), expected)
                    self.assertEqual(run.call_args_list[-1].args[0][-4:-1], ["plugins", "node", "-e"])
                    self.assertNotIn("sensitive", stdout.getvalue() + stderr.getvalue())

    def test_status_fails_when_a_service_is_unhealthy(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            stderr = StringIO()
            with (
                patch("tools.self_managed_deploy.operations.subprocess.run") as run,
                patch("sys.stderr", stderr),
            ):
                run.side_effect = [
                    subprocess.CompletedProcess([], 0, json.dumps({"services": {"worker": {}}}), ""),
                    subprocess.CompletedProcess(
                        [], 0, '{"Service":"worker","State":"running","Health":"unhealthy"}\n', ""
                    ),
                ]
                result = run_operation("status", compose_file)

        self.assertEqual(result, 1)
        self.assertIn("worker: running (unhealthy)", stderr.getvalue())

    def test_status_fails_when_no_containers_are_running(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            stderr = StringIO()
            with (
                patch("tools.self_managed_deploy.operations.subprocess.run") as run,
                patch("sys.stderr", stderr),
            ):
                run.side_effect = [
                    subprocess.CompletedProcess([], 0, json.dumps({"services": {"web": {}}}), ""),
                    subprocess.CompletedProcess([], 0, "", ""),
                ]
                result = run_operation("status", compose_file)

        self.assertEqual(result, 1)
        self.assertIn("No Compose containers were found", stderr.getvalue())

    def test_temporal_schema_initialization_requires_explicit_confirmation(self) -> None:
        with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
            result = run_operation("temporal-init", Path("data-1.json"), confirm=False)

        self.assertEqual(result, 2)
        run.assert_not_called()

    def test_temporal_namespace_initialization_requires_explicit_confirmation(self) -> None:
        with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
            result = run_operation("temporal-namespace-init", Path("data-1.json"), confirm=False)

        self.assertEqual(result, 2)
        run.assert_not_called()

    def test_temporal_namespace_initialization_runs_the_namespace_one_shot(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "data-1.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps({"services": {"temporal-namespace-setup": {}}})
                result = run_operation("temporal-namespace-init", compose_file, confirm=True)

        self.assertEqual(result, 0)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertEqual(commands[1][-4:], ["run", "--rm", "--no-deps", "temporal-namespace-setup"])

    def test_temporal_schema_initialization_runs_only_the_one_shot_setup_service(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "data-1.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps({"services": {"temporal-schema-setup": {}}})
                result = run_operation("temporal-init", compose_file, confirm=True)

        self.assertEqual(result, 0)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertEqual(len(commands), 2)
        self.assertIn("init", commands[0])
        self.assertEqual(commands[1][-4:], ["run", "--rm", "--no-deps", "temporal-schema-setup"])

    def test_preflight_rejects_missing_build_context_and_bind_mounts(self) -> None:
        compose_config = {
            "services": {
                "web": {"build": {"context": "/missing/repository", "dockerfile": "Dockerfile"}},
                "kafka-init": {"volumes": [{"type": "bind", "source": "/missing/topics.txt", "target": "/topics.txt"}]},
            }
        }
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps(compose_config)
                result = run_operation("preflight", compose_file)

        self.assertEqual(result, 2)
        self.assertEqual(run.call_count, 1)
        self.assertIn("init", run.call_args.args[0])
        self.assertIn("--profile", run.call_args.args[0])

    def test_status_reports_missing_services(self) -> None:
        with (
            patch("tools.self_managed_deploy.operations.subprocess.run") as run,
            patch("sys.stderr", new_callable=StringIO) as stderr,
        ):
            run.side_effect = [
                subprocess.CompletedProcess([], 0, '{"services":{"web":{},"worker":{}}}', ""),
                subprocess.CompletedProcess([], 0, '{"Service":"web","State":"running","Health":"healthy"}', ""),
            ]
            result = run_operation("status", Path("app.json"))
        self.assertEqual(result, 1)
        self.assertIn("Missing services: worker", stderr.getvalue())

    def test_status_ignores_compose_run_jobs_without_hiding_a_missing_or_crashed_service(self):
        job = '{"ID":"temp","Service":"worker","State":"created","Labels":"x=1,com.docker.compose.oneoff=True"}'
        running = '{"ID":"web","Service":"web","State":"running","Labels":"com.docker.compose.oneoff=False"}'
        crashed = '{"ID":"worker","Service":"worker","State":"exited"}'
        output = f"{job}\n{running}"
        with patch("sys.stderr", new_callable=StringIO):
            self.assertEqual(_report_status(output, {"web", "worker"}, quiet=True), 1)
            self.assertEqual(_report_status(output + "\n" + crashed, {"web", "worker"}, quiet=True), 1)
        with (
            patch("tools.self_managed_deploy.operations.subprocess.run") as run,
            patch("tools.self_managed_deploy.operations.time.sleep"),
        ):
            run.side_effect = [
                subprocess.CompletedProcess([], 0, output),
                subprocess.CompletedProcess([], 0, "web 0 start"),
            ] * 4
            self.assertEqual(_verify_app_runtime(["docker", "compose"], {"web"}), 0)
            self.assertNotIn("temp", run.call_args.args[0])

    def test_container_checks_use_same_docker_context_as_compose(self):
        command = ["sudo", "-n", "docker", "compose", "-f", "app.json"]
        with (
            patch("tools.self_managed_deploy.operations.subprocess.run") as run,
            patch("tools.self_managed_deploy.operations.time.sleep"),
        ):
            run.side_effect = [
                subprocess.CompletedProcess([], 0, '{"ID":"abc","Service":"web","State":"running"}'),
                subprocess.CompletedProcess([], 0, "abc 0 start"),
            ] * 4
            self.assertEqual(_verify_app_runtime(command, {"web"}), 0)
        self.assertEqual(run.call_args_list[1].args[0][:4], ["sudo", "-n", "docker", "inspect"])

    def test_up_detects_restarts_after_successful_compose_wait(self) -> None:
        for restart, expected in ((False, 0), (True, 1)):
            with (
                self.subTest(restart=restart),
                patch("tools.self_managed_deploy.operations.subprocess.run") as run,
                patch("tools.self_managed_deploy.operations.time.sleep"),
                patch("sys.stderr", new_callable=StringIO) as stderr,
            ):
                calls = [
                    subprocess.CompletedProcess([], 0, '{"services":{"web":{}}}', ""),
                    subprocess.CompletedProcess([], 0),
                ]
                for i in range(4):
                    calls.extend(
                        [
                            subprocess.CompletedProcess(
                                [], 0, '{"ID":"abc","Service":"web","State":"running","Health":"healthy"}', ""
                            ),
                            subprocess.CompletedProcess([], 0, f"abc {i if restart else 0} 2026-01-01T10:00:00Z", ""),
                        ]
                    )
                run.side_effect = calls
                result = run_operation("up", Path("app.json"))
                self.assertEqual(result, expected)
                if restart:
                    self.assertIn("restarted", stderr.getvalue())

    def test_preflight_resolves_all_optional_profiles(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps({"services": {}})
                result = run_operation("preflight", compose_file)

        self.assertEqual(result, 0)
        command = run.call_args_list[0].args[0]
        self.assertEqual(run.call_args_list[-1].args[0][-2:], ["config", "--quiet"])
        self.assertNotIn("--profile", run.call_args_list[-1].args[0])
        for profile in ("init", "temporal", "scheduler"):
            with self.subTest(profile=profile):
                self.assertIn(profile, command)

    def test_migrations_require_explicit_confirmation(self) -> None:
        with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
            result = run_operation("migrate", Path("compose.json"), confirm=False)

        self.assertEqual(result, 2)
        run.assert_not_called()

    def test_migrations_reject_a_compose_file_without_primary_only_init_services(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "app-2.json"
            compose_file.touch()
            stderr = StringIO()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run, patch("sys.stderr", stderr):
                run.return_value.stdout = json.dumps({"services": {"web": {}}})
                result = run_operation("migrate", compose_file, confirm=True)

        self.assertEqual(result, 2)
        self.assertIn("app-1", stderr.getvalue())
        self.assertEqual(run.call_count, 1)

    def test_migration_waits_for_the_first_app_router_in_both_layouts(self) -> None:
        for router in ("clickhouse-router", "app-clickhouse-router"):
            with self.subTest(router=router), patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                services = {
                    "cyclotron-node-migrate": {},
                    "kafka-init": {},
                    "personhog-etcd-init": {
                        "entrypoint": ["etcdctl", "--endpoints=http://example.com:2379", "txn"],
                        "environment": {"PERSONHOG_INITIAL_CHANGELOG": json.dumps(BOOTSTRAP)},
                    },
                    "web": {},
                    "personhog-tables-ready": {},
                    "migrator": {},
                    router: {},
                    "postgres-router": {},
                    "etcd-router": {},
                    "second-etcd-router": {},
                    "second-app-clickhouse-router": {},
                }
                run.return_value.stdout = json.dumps({"services": services})
                with patch("tools.self_managed_deploy.operations.initialize_kafka"):
                    self.assertEqual(run_operation("migrate", Path("app.json"), confirm=True), 0)
                start, check = [call.args[0] for call in run.call_args_list[1:3]]
                self.assertEqual(
                    start[-9:-3], ["--detach", "--no-build", "--no-deps", "--wait", "--wait-timeout", "120"]
                )
                self.assertEqual(set(start[-3:]), {router, "postgres-router", "etcd-router"})
                self.assertEqual(check[-3:-1], ["shell", "-c"])

    def test_migrations_run_checks_and_one_shot_jobs_before_application_migrations(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps(
                    {
                        "services": {
                            "cyclotron-node-migrate": {},
                            "behavioral-cohorts-migrate": {},
                            "kafka-init": {},
                            "personhog-etcd-init": {
                                "entrypoint": ["etcdctl", "--endpoints=http://example.com:2379", "txn"],
                                "environment": {"PERSONHOG_INITIAL_CHANGELOG": json.dumps(BOOTSTRAP)},
                            },
                            "web": {},
                            "personhog-tables-ready": {},
                            "migrator": {},
                        }
                    }
                )
                with patch("tools.self_managed_deploy.operations.initialize_kafka") as initialize:
                    result = run_operation("migrate", compose_file, confirm=True)
                    initialize.assert_called_once()

        self.assertEqual(result, 0)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertIn("--profile", commands[0])
        self.assertIn("init", commands[0])
        self.assertEqual(commands[0][-3:], ["config", "--format", "json"])
        self.assertEqual(
            [command[-1] for command in commands[2:]],
            [
                "check",
                "cyclotron-node-migrate",
                "behavioral-cohorts-migrate",
                "./bin/migrate",
                "--verify-writes",
                "personhog-tables-ready",
                "register_temporal_search_attributes",
                "--apply",
            ],
        )
        self.assertEqual(commands[-1][-5:], ["web", "python", "manage.py", "local_subscription_schedule", "--apply"])
        self.assertEqual(run.call_args_list[-1].kwargs["timeout"], 120)
        migration_command = next(command for command in commands if command[-1] == "./bin/migrate")
        self.assertNotIn("--no-deps", migration_command)
        self.assertEqual(migration_command[-2], "migrator")
        self.assertEqual(commands[1][-3:-1], ["shell", "-c"])
        for command in commands[1:3]:
            user = command.index("--user")
            self.assertEqual(command[user + 1 : user + 3], ["nobody", "web"])
        ready = next(call for call in run.call_args_list if call.args[0][-1] == "personhog-tables-ready")
        self.assertEqual(ready.kwargs["timeout"], 300)
        self.assertIn("posthog.local_access", commands[1][-1])
        self.assertFalse(any("build" in command for command in commands))
        self.assertFalse(any(command[-1] == "up" for command in commands))

    def test_up_starts_services_already_selected_by_the_node_compose_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps({"services": {}})
                result = run_operation("up", compose_file)

        self.assertEqual(result, 0)
        command = run.call_args_list[-1].args[0]
        self.assertNotIn("--profile", command)
        self.assertEqual(command[-6:], ["up", "--detach", "--no-build", "--wait", "--wait-timeout", "300"])

    def test_up_supports_legacy_scheduler_profiles(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps({"services": {}})
                result = run_operation("up", compose_file, scheduler=True)

        self.assertEqual(result, 0)
        command = run.call_args_list[-1].args[0]
        self.assertIn("--profile", command)
        self.assertIn("scheduler", command)

    def test_up_can_start_temporal_cluster_profile(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            with patch("tools.self_managed_deploy.operations.subprocess.run") as run:
                run.return_value.stdout = json.dumps({"services": {}})
                result = run_operation("up", compose_file, temporal=True)

        self.assertEqual(result, 0)
        command = run.call_args_list[-1].args[0]
        self.assertIn("--profile", command)
        self.assertIn("temporal", command)

    def test_propagates_failed_compose_operations(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            compose_file = Path(directory) / "compose.json"
            compose_file.touch()
            with patch(
                "tools.self_managed_deploy.operations.subprocess.run",
                side_effect=subprocess.CalledProcessError(1, ["docker", "compose"]),
            ):
                result = run_operation("up", compose_file)

        self.assertEqual(result, 1)


if __name__ == "__main__":
    unittest.main()

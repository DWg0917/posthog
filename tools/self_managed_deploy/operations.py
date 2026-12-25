import os
import re
import sys
import json
import stat
import time
import fcntl
import argparse
import tempfile
import ipaddress
import subprocess
from collections.abc import Callable, Sequence
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from tools.self_managed_deploy.analytics_scaling import analytics_up_args, scale_analytics
from tools.self_managed_deploy.build_space import DEFAULT_RESERVE_GIB, build_filesystems, run_build
from tools.self_managed_deploy.changelog import initial_changelog, initialize_kafka
from tools.self_managed_deploy.cluster_health import ClusterChecks, arp_capacity, report
from tools.self_managed_deploy.compact import (
    LAYOUT_LABEL,
    check_node_address,
    check_storage_mounts,
    host_layout,
    kafka_service,
)
from tools.self_managed_deploy.compact_health import CompactChecks, data_disk
from tools.self_managed_deploy.ingress import origin_status
from tools.self_managed_deploy.kraft import KRAFT_SERVICES
from tools.self_managed_deploy.realtime_cohorts import initialize_cohort_inputs
from tools.self_managed_deploy.storage_audit import BUCKETS, audit_storage

IMAGE_CHECK = """
from django.apps import apps
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured

if settings.EE_AVAILABLE or not settings.SELF_MANAGED_LOCAL_FEATURES or not apps.is_installed("posthog.local_access"):
    raise ImproperlyConfigured("Expected a self-managed image with local access enabled.")
"""


COHORT_CHECK = """
const { Client } = require("pg")
async function check() {
    const url = new URL(process.env.BEHAVIORAL_COHORTS_DATABASE_URL)
    if (url.pathname !== "/behavioral_cohorts" || process.env.COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED !== "true") {
        throw new Error()
    }
    const client = new Client({ connectionString: url.toString(), connectionTimeoutMillis: 4000, statement_timeout: 4000 })
    try {
        await client.connect()
        const { rows } = await client.query(`
            SELECT current_database() = 'behavioral_cohorts'
               AND NOT pg_is_in_recovery()
               AND current_setting('transaction_read_only') = 'off'
               AND has_sequence_privilege('public.cohort_membership_id_seq', 'USAGE')
               AND (SELECT count(*) = 6 FROM public._sqlx_migrations WHERE success AND version IN (
                 20250113000001, 20260826000001, 20260826000002, 20260826000003, 20260826000004, 20261111000001
               ))
               AND bool_and(has_table_privilege(tablename, privilege)) AS ready
              FROM unnest(ARRAY['public.cohort_membership', 'public.cohort_membership_consumer_progress',
                                 'public.cohort_membership_sweeps']) AS tablename
              CROSS JOIN unnest(ARRAY['SELECT','INSERT','UPDATE']) AS privilege
        `)
        if (!rows[0]?.ready) throw new Error()
        await client.query('SELECT team_id, cohort_id, person_id, in_cohort, version FROM public.cohort_membership LIMIT 0')
        await client.query('SELECT cluster, topic, partition, next_offset FROM public.cohort_membership_consumer_progress LIMIT 0')
        console.log('ready')
    } finally {
        await client.end()
    }
}
check().catch(() => { process.exitCode = 1 })
"""

MIGRATION_SERVICES = {
    "cyclotron-node-migrate",
    "kafka-init",
    "personhog-etcd-init",
    "personhog-tables-ready",
    "migrator",
    "web",
}


def build_targets(services: dict) -> list[str]:
    builds = {}
    for name, service in services.items():
        if not service.get("build"):
            continue
        image = service.get("image") or name
        if image in builds and builds[image][1] != service["build"]:
            raise ValueError(f"Two services build {image} from different sources.")
        builds.setdefault(image, (name, service["build"]))
    return [name for name, _ in builds.values()]


def storage_check(compose: list[str], config: dict) -> None:
    router = config.get("configs", {}).get("seaweedfs-haproxy", {}).get("content", "")
    addresses = re.findall(r"(?m)^[ \t]+server seaweedfs\d+ ([\d.]+):8333 check ", router)
    expected = 1 if config.get("services", {}).get("web", {}).get("labels", {}).get(LAYOUT_LABEL) == "app" else 3
    if len(addresses) != expected or len(set(addresses)) != expected or "web" not in config.get("services", {}):
        raise ValueError("Expected the application Compose file with the configured storage hosts.")
    args = []
    for address in addresses:
        ip = ipaddress.IPv4Address(address)
        if not ip.is_private or ip.is_loopback or ip.is_unspecified or ip.is_link_local or ip.is_reserved:
            raise ValueError("Expected a private storage address.")
        args.extend(["--reader", str(ip)])
    check = Path(__file__).with_name("storage_probe.py").read_text()
    subprocess.run(
        [*compose, "exec", "-T", "web", "python", "-Bu", "-", *args], input=check, text=True, check=True, timeout=360
    )


def _health_report(compose: list[str], services: dict, checks: dict[str, dict[str, int]], prometheus: bool) -> int:
    try:
        status = subprocess.run(
            [*compose, "ps", "--all", "--format", "json"], check=True, capture_output=True, text=True, timeout=20
        )
        containers = {"ok": int(_report_status(status.stdout, set(services), quiet=True) == 0), "probe_error": 0}
        if "origin" in checks:
            ready = {
                row["Service"]
                for row in _service_rows(status.stdout)
                if row.get("Health") == "healthy" and row.get("State") == "running"
            }
            for role in ("capture", "capture-standby"):
                containers[role.replace("-", "_") + "_ready"] = int(role in ready)
                if role not in ready:
                    containers["ok"] = 0
    except (OSError, subprocess.SubprocessError, AttributeError, TypeError, ValueError, KeyError):
        containers = {"ok": 0, "probe_error": 1}
    checks = {"containers": containers, **checks}
    if arp := arp_capacity():
        checks["arp"] = arp
    return report(checks, prometheus)


def run_operation(
    action: str,
    compose_file: Path,
    scheduler: bool = False,
    temporal: bool = False,
    confirm: bool = False,
    *,
    build_storage: Sequence[Path] | None = None,
    build_reserve_gib: int = DEFAULT_RESERVE_GIB,
    prometheus: bool = False,
    bucket: str | None = None,
    processors: int | None = None,
) -> int:
    if (action == "scale-analytics") != (processors is not None):
        sys.stderr.write("Specify --processors with scale-analytics only.\n")
        return 2
    if (action == "storage-audit" and bucket not in BUCKETS) or (action != "storage-audit" and bucket is not None):
        sys.stderr.write("Specify a deployment bucket with storage-audit only.\n")
        return 2
    if prometheus and action not in {"cluster-check", "app-check"}:
        sys.stderr.write("Use --prometheus with cluster-check or app-check.\n")
        return 2
    if action == "kafka-format" and not confirm:
        sys.stderr.write("Use --yes after checking the new Kafka data volumes on this host.\n")
        return 2
    if action in {"migrate", "temporal-init", "temporal-namespace-init"} and not confirm:
        if action == "temporal-namespace-init":
            sys.stderr.write(
                "Temporal namespace setup changes shared state. Rerun with --yes after reviewing the target.\n"
            )
        else:
            sys.stderr.write(
                "Database schema setup changes shared schemas. Rerun with --yes after reviewing the target.\n"
            )
        return 2

    compose = ["docker", "compose"]
    if action in {"preflight", "build"}:
        for profile in ("init", "temporal", "scheduler"):
            compose.extend(["--profile", profile])
    elif action in {"migrate", "temporal-init", "temporal-namespace-init"}:
        compose.extend(["--profile", "init"])
    if action in {"up", "status", "cluster-check", "storage-audit"}:
        if scheduler and action in {"up", "status"}:
            compose.extend(["--profile", "scheduler"])
        if temporal or action in {"cluster-check", "storage-audit"}:
            compose.extend(["--profile", "temporal"])
    compose.extend(["-f", str(compose_file.resolve())])
    try:
        resolved = subprocess.run([*compose, "config", "--format", "json"], check=True, capture_output=True, text=True)
        compose_config = json.loads(resolved.stdout)
    except (json.JSONDecodeError, subprocess.CalledProcessError) as error:
        sys.stderr.write("Unable to resolve the rendered Compose configuration.\n")
        if (
            action not in {"cluster-check", "storage-audit", "app-check", "scale-analytics"}
            and isinstance(error, subprocess.CalledProcessError)
            and error.stderr
        ):
            sys.stderr.write(f"{error.stderr.strip()}\n")
        return error.returncode if isinstance(error, subprocess.CalledProcessError) else 1

    services = compose_config.get("services")
    if action == "migrate" and (not isinstance(services, dict) or not MIGRATION_SERVICES <= services.keys()):
        sys.stderr.write("Database migrations and initialization must run from the app-1 Compose configuration.\n")
        return 2
    if action == "temporal-init" and (not isinstance(services, dict) or "temporal-schema-setup" not in services):
        sys.stderr.write("Temporal schema setup must run from the first data host or compact infrastructure host.\n")
        return 2
    if action == "temporal-namespace-init" and (
        not isinstance(services, dict) or "temporal-namespace-setup" not in services
    ):
        sys.stderr.write("Temporal namespace setup must run from the first data host or compact infrastructure host.\n")
        return 2

    if action == "app-check":
        try:
            origin = origin_status(services)
        except (ValueError, TypeError, KeyError, AttributeError):
            sys.stderr.write("Use a rendered application Compose file with a private CLB listener.\n")
            return 2
        return _health_report(compose, services, {"origin": origin}, prometheus)
    if action in {"cluster-check", "storage-audit"}:
        try:
            if host := host_layout(services):
                if action == "storage-audit" and host[0] != "infra":
                    raise ValueError("Storage audit requires a storage host.")
                cluster = CompactChecks(compose, services, compose_config.get("configs") or {}, *host)
            else:
                cluster = ClusterChecks(compose, services, configs=compose_config.get("configs"))
        except (ValueError, TypeError, KeyError, AttributeError):
            sys.stderr.write("Use the rendered Compose file for the selected data role.\n")
            return 2
        if action == "storage-audit" and bucket is not None:
            try:
                audit = audit_storage(cluster, bucket)
            except (ValueError, KeyError, IndexError, TypeError, AttributeError, subprocess.SubprocessError):
                sys.stderr.write(
                    "Storage verification did not complete. Check the bucket, cluster health, file references, concurrent writes and the maintenance lock.\n"
                )
                return 1
            sys.stdout.write(json.dumps(audit, sort_keys=True) + "\n")
            return 0 if audit["ok"] else 1
        metrics = cluster.collect()
        if host:
            metrics.update(ClusterChecks.run_probes({"data_disk": lambda: data_disk(compose_config, *host)}))
        return _health_report(compose, services, metrics, prometheus)

    compact_migration = action == "migrate" and compose_config.get("name", "").startswith("posthog-compact-")
    if compact_migration or action in {
        "kafka-format",
        "preflight",
        "up",
        "coordination-up",
        "scale-analytics",
        "temporal-init",
        "temporal-namespace-init",
    }:
        try:
            check_node_address(compose_config)
            check_storage_mounts(compose_config)
        except (OSError, KeyError, TypeError, AttributeError, ValueError, subprocess.SubprocessError):
            sys.stderr.write(
                f"Check this host's role, private addresses, data mount and volume directories before {action}.\n"
            )
            return 2
    if action == "scale-analytics" and processors is not None:
        try:
            scale_analytics(compose, compose_config, processors)
        except ValueError as error:
            sys.stderr.write(f"Cannot scale analytics. {error}\n")
            return 2
        except (OSError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
            sys.stderr.write(
                "Could not verify all processors. Check the running containers, deployment lock and local state. "
                "Some replicas may have started. Retry the same target after checking their health.\n"
            )
            return 1
        return 0
    missing_paths = _missing_local_paths(compose_config)
    if missing_paths:
        sys.stderr.write("Compose references missing local paths:\n")
        for service, path in missing_paths:
            sys.stderr.write(f"  {service}: {path}\n")
        return 2

    commands: list[list[str]] = []
    if action == "migrate":
        try:
            initial_changelog(services["personhog-etcd-init"])
        except ValueError as error:
            sys.stderr.write(f"{error}\n")
            return 2

    if action == "preflight":
        arp = arp_capacity()
        if arp and arp["entries"] * 10 >= arp["limit"] * 9:
            sys.stderr.write(
                f"IPv4 neighbor table on the local host is at {arp['entries']}/{arp['limit']} entries. "
                "Check ARP overflows and available capacity before adding containers.\n"
            )
        commands.append(["docker", "compose", "-f", str(compose_file.resolve()), "config", "--quiet"])
    elif action == "status":
        commands.append([*compose, "ps", "--all", "--format", "json"])
    elif action == "kafka-format":
        if not isinstance(services, dict) or not set(KRAFT_SERVICES) <= services.keys() or "redpanda" in services:
            sys.stderr.write("Use an Apache Kafka data host configuration for kafka-format.\n")
            return 2
        count = (
            len(services["kafka-controller"].get("environment", {}).get("INITIAL_CONTROLLERS", "").split(","))
            if services["kafka-controller"].get("labels", {}).get(LAYOUT_LABEL) == "kafka"
            else 1
        )
        targets = [kafka_service(role, index) for index in range(1, count + 1) for role in ("controller", "broker")]
        if count not in (1, 3) or set(targets) != {
            s for s in services if s.startswith(("kafka-broker", "kafka-controller"))
        }:
            sys.stderr.write("Check the complete set of broker and controller volumes.\n")
            return 2
        for name in targets:
            commands.append([*compose, "run", "--rm", "--no-deps", "-T", name, "format"])
    elif action == "coordination-up":
        if not services or any(
            services.get(name, {}).get("labels", {}).get(LAYOUT_LABEL) not in {"app", "infra"}
            for name in ("etcd", "zookeeper")
        ):
            sys.stderr.write("Use a compact app or infrastructure node.\n")
            return 2
        commands.append([*compose, "up", "--detach", "--no-build", "--no-deps", "etcd", "zookeeper"])
    elif action == "temporal-init":
        commands.append([*compose, "run", "--rm", "--no-deps", "temporal-schema-setup"])
    elif action == "temporal-namespace-init":
        commands.append([*compose, "run", "--rm", "--no-deps", "temporal-namespace-setup"])
    elif action == "build":
        try:
            commands.extend([*compose, "build", name] for name in build_targets(services))
        except ValueError as error:
            sys.stderr.write(f"{error}\n")
            return 2
    elif action == "migrate":
        routers = sorted(
            name
            for name in services
            if name
            in {
                "clickhouse-router",
                "app-clickhouse-router",
                "postgres-router",
                "redis-router",
                "flags-redis-router",
                "valkey-router",
                "seaweedfs-router",
                "temporal-router",
                "etcd-router",
            }
        )
        if routers:
            commands.append(
                [*compose, "up", "--detach", "--no-build", "--no-deps", "--wait", "--wait-timeout", "120", *routers]
            )
        commands.extend(
            [
                [
                    *compose,
                    "run",
                    "--rm",
                    "--no-deps",
                    "--user",
                    "nobody",
                    "web",
                    "python",
                    "manage.py",
                    "shell",
                    "-c",
                    IMAGE_CHECK,
                ],
                [*compose, "run", "--rm", "--no-deps", "--user", "nobody", "web", "python", "manage.py", "check"],
                [*compose, "run", "--rm", "--no-deps", "kafka-init"],
                [*compose, "run", "--rm", "cyclotron-node-migrate"],
                *(
                    [[*compose, "run", "--rm", "behavioral-cohorts-migrate"]]
                    if "behavioral-cohorts-migrate" in services
                    else []
                ),
                [*compose, "run", "--rm", "migrator", "./bin/migrate"],
                [
                    *compose,
                    "run",
                    "--rm",
                    "--no-deps",
                    "web",
                    "python",
                    "manage.py",
                    "local_event_storage",
                    "--verify-writes",
                ],
                [*compose, "run", "--rm", "--no-deps", "personhog-tables-ready"],
                [
                    *compose,
                    "run",
                    "--rm",
                    "--no-deps",
                    "web",
                    "python",
                    "manage.py",
                    "register_temporal_search_attributes",
                ],
                [
                    *compose,
                    "run",
                    "--rm",
                    "--no-deps",
                    "web",
                    "python",
                    "manage.py",
                    "local_subscription_schedule",
                    "--apply",
                ],
            ]
        )
    elif action not in {"up", "storage-check"}:
        raise ValueError(f"unsupported operation: {action}")

    try:
        if action == "up":
            with analytics_up_args(compose, compose_config) as extra:
                subprocess.run(
                    [*compose, "up", "--detach", "--no-build", "--wait", "--wait-timeout", "300", *extra], check=True
                )
        if action == "storage-check":
            storage_check(compose, compose_config)
            return 0
        if action == "build" and commands:
            paths = build_storage or build_filesystems()
            for command in commands:
                run_build(command, paths, build_reserve_gib)
            return 0
        for command in commands:
            if action == "status":
                result = subprocess.run(command, check=True, capture_output=True, text=True)
                return _report_status(result.stdout, set(services or {})) or _verify_cohort_storage(
                    compose, services or {}
                )
            if command[-1] == "kafka-init":
                initialize_kafka(compose, services)
                initialize_cohort_inputs(compose, services)
            elif command[-2:] == ["local_subscription_schedule", "--apply"]:
                subprocess.run(command, check=True, timeout=120)
            elif command[-1] == "personhog-tables-ready":
                subprocess.run(command, check=True, timeout=300)
            else:
                subprocess.run(command, check=True)
        if action == "up" and services and "web" in services:
            return _verify_app_runtime(compose, set(services)) or _verify_cohort_storage(compose, services)
    except OSError:
        sys.stderr.write("Check Docker, the local deployment state directory and any concurrent deployment.\n")
        return 1
    except subprocess.TimeoutExpired as error:
        sys.stderr.write(
            f"Timed out after {error.timeout}s during {action}. Check broker, etcd and database readiness.\n"
        )
        return 1
    except ValueError as error:
        sys.stderr.write(f"Cannot run {action}. {error}\n")
        return 2
    except subprocess.CalledProcessError as error:
        sys.stderr.write(f"Docker Compose operation failed with exit code {error.returncode}.\n")
        return error.returncode or 1
    return 0


def _verify_cohort_storage(compose: list[str], services: dict) -> int:
    environment = services.get("plugins", {}).get("environment", {})
    if environment.get("COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED") != "true":
        return 0
    result = subprocess.run(
        [*compose, "exec", "-T", "--workdir", "/code/nodejs", "plugins", "node", "-e", COHORT_CHECK],
        capture_output=True,
        text=True,
        timeout=20,
    )
    if result.returncode or result.stdout.strip() != "ready":
        sys.stderr.write("Cohort storage is unavailable. Check the app-1 migrations and the plugin database role.\n")
        return 1
    sys.stdout.write("Cohort storage is ready for versioned writes.\n")
    return 0


def _verify_app_runtime(compose: list[str], expected: set[str]) -> int:
    previous: list[str] = []
    for round_number in range(4):
        if round_number:
            time.sleep(15)
        result = subprocess.run(
            [*compose, "ps", "--all", "--format", "json"], check=True, capture_output=True, text=True
        )
        if _report_status(result.stdout, expected, quiet=round_number < 3):
            return 1
        rows = _service_rows(result.stdout)
        ids = sorted(row["ID"] for row in rows)
        observed = subprocess.run(
            [
                *compose[: compose.index("compose")],
                "inspect",
                "--type",
                "container",
                "--format",
                "{{.Id}} {{.RestartCount}} {{.State.StartedAt}}",
                *ids,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        current = observed.stdout.splitlines()
        if len(current) != len(ids) or (previous and current != previous):
            sys.stderr.write("Containers changed or restarted during application startup. Check the service logs.\n")
            return 1
        previous = current
    return 0


def _service_rows(output: str) -> list[dict]:
    rows = (json.loads(line) for line in output.splitlines() if line.strip())
    return [row for row in rows if "com.docker.compose.oneoff=true" not in row.get("Labels", "").lower().split(",")]


def _report_status(output: str, expected: set[str] | None = None, *, quiet: bool = False) -> int:
    try:
        containers = _service_rows(output)
    except json.JSONDecodeError:
        sys.stderr.write("Unable to parse Docker Compose container status output.\n")
        return 1

    if not containers:
        sys.stderr.write("No Compose containers were found for this node.\n")
        return 1

    failed = False
    missing = (expected or set()) - {row.get("Service") for row in containers}
    if missing:
        sys.stderr.write(f"Missing services: {', '.join(sorted(missing))}\n")
        failed = True
    for container in sorted(containers, key=lambda item: str(item.get("Service", ""))):
        service = str(container.get("Service", "<unknown>"))
        state = str(container.get("State", "unknown")).lower()
        health = str(container.get("Health", "")).lower()
        suffix = f" ({health})" if health else ""
        ok = state == "running" and health in {"", "healthy"}
        if not ok or not quiet:
            stream = sys.stdout if ok else sys.stderr
            stream.write(f"{service}: {state}{suffix}\n")
        if not ok:
            failed = True
    return 1 if failed else 0


def _geoip_issue(path: Path) -> str | None:
    try:
        if not path.is_file() or path.is_symlink() or not path.stat().st_mode & 0o004:
            return "mount a regular file readable by the unprivileged containers"
        if path.suffix == ".mmdb":
            with path.open("rb") as source:
                source.seek(max(0, path.stat().st_size - 131072))
                if b"\xab\xcd\xefMaxMind.com" not in source.read():
                    return "the GeoIP database is incomplete"
        else:
            metadata = json.loads(path.read_text())
            if not isinstance(metadata, dict) or not metadata.get("date"):
                return "the GeoIP metadata needs a date"
    except (OSError, ValueError):
        return "unable to read the GeoIP file"
    return None


def _missing_local_paths(compose_config: dict[str, object]) -> list[tuple[str, str]]:
    services = compose_config.get("services")
    if not isinstance(services, dict):
        return [("<compose>", "services mapping is missing")]

    missing: list[tuple[str, str]] = []
    for service_name, service in services.items():
        if not isinstance(service, dict):
            continue
        build = service.get("build")
        if isinstance(build, dict):
            context = Path(str(build.get("context", "")))
            if not context.is_dir():
                missing.append((service_name, str(context)))
            else:
                dockerfile = Path(str(build.get("dockerfile", "Dockerfile")))
                dockerfile_path = dockerfile if dockerfile.is_absolute() else context / dockerfile
                if not dockerfile_path.is_file():
                    missing.append((service_name, str(dockerfile_path)))

        volumes = service.get("volumes")
        if isinstance(volumes, list):
            for volume in volumes:
                if not isinstance(volume, dict) or volume.get("type") != "bind":
                    continue
                source = Path(str(volume.get("source", "")))
                if not source.exists():
                    missing.append((service_name, str(source)))
                elif volume.get("target") in {"/share/GeoLite2-City.mmdb", "/share/GeoLite2-City.json"}:
                    issue = _geoip_issue(source)
                    if issue:
                        missing.append((service_name, f"{source} ({issue})"))
    return missing


TEXTFILE_NAMES = {
    "posthog_cluster_clickhouse_max_lost_part_count": "posthog_cluster_clickhouse_max_lost_parts",
    "posthog_cluster_seaweedfs_incorrect_copy_count": "posthog_cluster_seaweedfs_volumes_with_incorrect_copies",
}

HEALTH_HELP = {
    "clickhouse_max_lost_parts": "Highest lost part count reported by a ClickHouse replica.",
    "seaweedfs_volumes_with_incorrect_copies": "Volumes with a different number of replicas than the storage policy requires.",
    "ok": "Whether all required checks passed on this host.",
    "export_error": "Whether the collector could not produce a valid sample.",
    "sample_timestamp_seconds": "Unix time when the health check started.",
    "arp_entries": "Current number of IPv4 neighbor entries.",
    "arp_limit": "Hard limit on IPv4 neighbor entries.",
    "arp_overflows_total": "IPv4 neighbor table overflows since boot.",
    "clickhouse_max_used_percent": "Highest disk usage percentage among ClickHouse data disks.",
    "clickhouse_max_lag_seconds": "Maximum observed ClickHouse replica delay in seconds.",
    "clickhouse_read_fallback_shards": "Shards using a fallback read route.",
    "clickhouse_write_fallback_shards": "Shards using a fallback write route.",
    "seaweedfs_growth_nodes": "Storage nodes with capacity for volume growth.",
    "seaweedfs_free_slots": "Available SeaweedFS volume slots across the cluster.",
    "personhog_owner": "Application node number holding the active PersonHog lease.",
}


def _health_metadata(line: str) -> str:
    name = line.partition(" ")[0]
    key = name.removeprefix("posthog_cluster_")
    metric_type = "counter" if key == "arp_overflows_total" else "gauge"
    description = HEALTH_HELP.get(key)
    if not description:
        part, _, field = key.rpartition("_")
        if key.startswith("consumers_") and field in {"lag", "members", "ready"}:
            group = part.removeprefix("consumers_")
            description = {
                "lag": f"Total offset lag for Kafka group {group}, or -1 when unavailable.",
                "members": f"Members in Kafka consumer group {group}.",
                "ready": f"Whether Kafka group {group} is stable with enough members.",
            }[field]
        elif key.endswith("_probe_error"):
            description = f"Whether the {key.removesuffix('_probe_error').replace('_', ' ')} check could not complete."
        elif field in ("ok", "ready"):
            description = f"Whether the {part.replace('_', ' ')} check passed."
        else:
            description = f"Current {key.replace('_', ' ')} reported by the cluster probe."
    return f"# HELP {name} {description}\n# TYPE {name} {metric_type}\n{line}\n"


def publish_health(directory: Path, probe: Callable[[], int]) -> int:
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
        raise ValueError("Use a collector directory owned by the probe account with no other writers.")
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        started = int(time.time())
        with redirect_stdout(StringIO()) as output:
            try:
                code = probe()
            except (
                OSError,
                ValueError,
                TypeError,
                KeyError,
                AttributeError,
                RuntimeError,
                IndexError,
                subprocess.SubprocessError,
            ):
                code = 1
                output.seek(0)
                output.truncate()
        lines = []
        for sample in output.getvalue().splitlines():
            metric, separator, value = sample.partition(" ")
            lines.append(TEXTFILE_NAMES.get(metric, metric) + separator + value)
        valid = (
            code in (0, 1)
            and bool(lines)
            and all(
                line.split(" ", 1)[0]
                not in ("posthog_cluster_export_error", "posthog_cluster_sample_timestamp_seconds")
                for line in lines
            )
            and lines[0] == f"posthog_cluster_ok {int(code == 0)}"
            and all(re.fullmatch(r"posthog_cluster_[a-z0-9_]+ -?[0-9]+", line) for line in lines)
            and len({line.split()[0] for line in lines}) == len(lines)
        )
        if not valid:
            lines = ["posthog_cluster_ok 0"]
            code = code or 1
        lines.extend(
            [f"posthog_cluster_export_error {int(not valid)}", f"posthog_cluster_sample_timestamp_seconds {started}"]
        )
        with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.writelines(_health_metadata(line) for line in lines)
                stream.flush()
                os.fchmod(stream.fileno(), 0o644)
                os.fsync(stream.fileno())
                os.replace(temporary, directory / "posthog.prom")
                os.fsync(fd)
            finally:
                temporary.unlink(missing_ok=True)
        return code
    finally:
        os.close(fd)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build and run a self-managed PostHog Compose stack.")
    parser.add_argument(
        "action",
        choices=(
            "preflight",
            "build",
            "migrate",
            "temporal-init",
            "kafka-format",
            "coordination-up",
            "scale-analytics",
            "temporal-namespace-init",
            "up",
            "status",
            "storage-check",
            "storage-audit",
            "cluster-check",
            "app-check",
        ),
    )
    parser.add_argument("--processors", type=int, help="Target number of analytics workers on this app host.")
    parser.add_argument("--bucket", choices=BUCKETS, help="Bucket to inspect with storage-audit.")
    parser.add_argument("--compose", required=True, type=Path, help="rendered Compose JSON file")
    parser.add_argument("--prometheus", action="store_true", help="print health metrics in Prometheus text format")
    parser.add_argument(
        "--scheduler",
        action="store_true",
        help="enable the scheduler profile on older rendered configurations",
    )
    parser.add_argument("--temporal", action="store_true", help="include the Temporal server profile in up or status")
    parser.add_argument(
        "--build-storage",
        type=Path,
        action="append",
        help="Check this local builder filesystem. Repeat for separate disks.",
    )
    parser.add_argument(
        "--build-reserve-gib",
        type=int,
        default=DEFAULT_RESERVE_GIB,
        help="Cancel a build if the available space on any builder disk drops below this many GiB (default 12).",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="confirm migrations, Temporal initialization or first-time Kafka storage setup",
    )
    parser.add_argument(
        "--textfile-directory", type=Path, help="Publish a health sample to the node exporter collector directory."
    )
    args = parser.parse_args(argv)
    if args.textfile_directory is not None and args.processors is not None:
        parser.error("Use --processors only with scale-analytics.")
    if args.textfile_directory is not None:
        if args.action not in {"cluster-check", "app-check"} or args.prometheus or args.bucket is not None:
            sys.stderr.write(
                "Use --textfile-directory with app-check or cluster-check and omit --prometheus and --bucket.\n"
            )
            return 2
        try:
            return publish_health(
                args.textfile_directory, lambda: run_operation(args.action, args.compose, prometheus=True)
            )
        except (OSError, ValueError):
            sys.stderr.write(
                "Could not publish health metrics. Check the directory owner, permissions, free space and concurrent probes.\n"
            )
            return 1
    return run_operation(
        args.action,
        args.compose,
        scheduler=args.scheduler,
        temporal=args.temporal,
        confirm=args.yes,
        build_storage=args.build_storage,
        build_reserve_gib=args.build_reserve_gib,
        prometheus=args.prometheus,
        bucket=args.bucket,
        processors=args.processors,
    )


if __name__ == "__main__":
    raise SystemExit(main())

"""Verify capture, session and database continuity inside a disposable compact lab."""

import time
import logging
import argparse
import subprocess
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from tools.self_managed_deploy.analytics_probe import check_analytics
from tools.self_managed_deploy.app_lab import DOMAIN, compact_balancer
from tools.self_managed_deploy.app_probe import PREFIXES, monitor_session
from tools.self_managed_deploy.cluster_health import arp_capacity, group_summary
from tools.self_managed_deploy.cluster_probe import REPLICA_TABLES, wait_for
from tools.self_managed_deploy.compact import kafka_service
from tools.self_managed_deploy.compact_lab import EXIT_FORMAT, check_shutdown
from tools.self_managed_deploy.compact_routes import WRITE_LOG, check_layout, check_routes
from tools.self_managed_deploy.compact_runtime import CompactApp, CompactData
from tools.self_managed_deploy.event_probe import CaptureWindow, query_by_id
from tools.self_managed_deploy.export_probe import start_export, verify_download
from tools.self_managed_deploy.ingress import probe_origin
from tools.self_managed_deploy.kraft_health import _partitions
from tools.self_managed_deploy.scheduler_probe import probe_scheduler

logger = logging.getLogger(__name__)
PRIMARIES = {prefix + "capture:3000" for prefix in PREFIXES.values()}
SCENARIOS = (
    "baseline",
    "sdk",
    "capture-1",
    "capture-2",
    "crash-1",
    "crash-2",
    "app-1",
    "app-2",
    "ch-1",
    "ch-2",
    "postgresql",
    "redis",
    "ch-backlog",
    "kafka-broker",
    "kafka-controller",
    "kafka-host",
)


def check_sdk_routes(window: CaptureWindow, targets: set[str]) -> None:
    if not window.pilot.is_cluster_lab or not targets or not targets <= PRIMARIES:
        raise ValueError("Use the isolated lab and its primary event receivers.")
    for path in ("/e", "/i/v0/e", "/capture", "/batch"):
        for suffix in ("", "/"):
            seen = set()
            for _ in range(len(targets)):
                batch = []
                for _ in range(2 if path == "/batch" else 1):
                    uid = str(uuid4())
                    person = f"sdk-{uid}"
                    window.expected[uid] = person
                    batch.append(
                        {
                            "uuid": uid,
                            "event": f"pilot_handoff_{window.marker}",
                            "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds"),
                            "distinct_id": person,
                            "properties": {"Region": "sdk", "$process_person_profile": False},
                        }
                    )
                if path == "/batch":
                    body = {"api_key": window.token, "batch": batch}
                elif path == "/capture":
                    body = {"api_key": window.token, **batch[0]}
                else:
                    body = batch[0]
                    body["properties"].update(token=window.token, distinct_id=body.pop("distinct_id"))
                start = time.monotonic()
                response = window.pilot.request(path + suffix, body)
                window.longest = max(window.longest, time.monotonic() - start)
                upstream = response.headers.get("X-Lab-Capture")
                seen.add(upstream)
                window.upstreams[upstream] += 1
            if seen != targets:
                raise RuntimeError(f"Check event receiver selection for {path}{suffix}.")
    logger.info("Sent SDK single and batch events through eight paths to %d active receivers.", len(targets))


def copies_match(rows: list[dict], expected: dict[str, str], replicas: set[str]) -> bool:
    return bool(expected and replicas) and Counter(
        (row["replica"], row["id"], row["person"]) for row in rows
    ) == Counter((replica, event, person) for replica in replicas for event, person in expected.items())


def replicated(lab: CompactData, window: CaptureWindow) -> bool:
    for table in REPLICA_TABLES:
        rows = query_by_id(
            lab,
            window.team,
            window.marker,
            f"""
            SELECT getMacro('replica') AS replica, toString(uuid) AS id, distinct_id AS person
            FROM clusterAllReplicas('posthog_migrations', posthog.{table})
            WHERE team_id={{team:Int64}} AND event=concat('pilot_handoff_', toString({{marker:UUID}}))
              AND timestamp >= now() - INTERVAL 1 HOUR
            SETTINGS skip_unavailable_shards=0
        """,
        )
        if not copies_match(rows, window.expected, lab.replicas):
            return False
    return True


def pending_offsets(lab: CompactData, metrics: dict[str, int]) -> dict[str, int]:
    pending = {key.removesuffix("_lag"): value for key, value in metrics.items() if key.endswith("_lag") and value}
    for name in ("personhog-writer", "personhog-changelog-relay"):
        label = name.replace("-", "_")
        if pending.get(label) != 1:
            continue
        rows = [
            line.split()
            for line in lab.kafka("group", "describe", name).splitlines()
            if line.startswith("personhog_updates ")
        ]
        if len(rows) != 1 or len(rows[0]) < 6:
            continue
        _, partition, current, _, end, lag = rows[0][:6]
        if partition != "0" or lag != "1" or not current.isdecimal() or end != str(int(current) + 1):
            continue
        record = lab.compose(
            "exec",
            "-T",
            "kafka-client",
            "rpk",
            "-X",
            f"brokers={lab.brokers}",
            "topic",
            "consume",
            "personhog_updates",
            "-p",
            "0",
            "-o",
            current,
            "-n",
            "1",
            "--print-control-records",
            "-f",
            r"%o %a{control-bit;bool} %k{hex}\n",
            timeout=10,
        )
        if record.strip() == f"{current} true 00000001":
            logger.info("%s raw lag 1 is a Kafka transaction commit at offset %s.", name, current)
            del pending[label]
    return pending


def processor_restarts(app: CompactApp, scenario: str) -> dict[str, int]:
    if scenario == "kafka-host":
        services = [
            prefix + worker for prefix in PREFIXES.values() for worker in ("property-defs-rs", "property-defs-ai")
        ]
    else:
        services = app.node_processors
        required = {prefix + "ingestion-analytics-processor" for prefix in PREFIXES.values()}
        if not required <= set(services):
            raise RuntimeError("Both analytics processors must be present.")
    ids = app.compose("ps", "--all", "-q", *services).split()
    if len(set(ids)) != len(services):
        raise RuntimeError("Start both sets of workers before checking restarts.")
    output = subprocess.check_output(
        [*app.docker, "inspect", "--type", "container", "--format", "{{.Id}} {{.RestartCount}}", *ids],
        text=True,
        timeout=15,
    )
    counts = {identifier: int(count) for identifier, count in (line.split() for line in output.splitlines())}
    if len(counts) != len(ids):
        raise RuntimeError("Missing restart counts for application workers.")
    return counts


def check_processor_recovery(before: dict[str, int], after: dict[str, int], scenario: str = "postgresql") -> None:
    if len(before) < 2 or before.keys() != after.keys():
        raise RuntimeError("The worker containers changed during the drill.")
    changes = [after[key] - count for key, count in before.items()]
    if any(delta not in (0, 1) for delta in changes):
        raise RuntimeError(f"Unexpected worker restart counts during {scenario} {changes}.")
    logger.info("Worker restarts during %s %s.", scenario, changes)


def kafka_transition(lab: CompactData, previous: tuple[int, int] | None) -> bool:
    try:
        if previous:
            leader, epoch = lab.controller_leader()
            if previous[0] == leader or previous[1] >= epoch:
                return False
            logger.info("Kafka controller moved from node %d to %d at epoch %d.", previous[0], leader, epoch)
            return True
        output = lab.compose(
            "exec",
            "-T",
            "kafka-broker-2",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            ",".join(lab.brokers.split(",")[1:]),
            "--describe",
            timeout=30,
        )
        counts, state = _partitions(output, {1, 2, 3}, required_isr={2, 3})
        if not counts or state["leaderless"] or state["unsafe_topics"] or state["non_triplicated_topics"]:
            return False
        logger.info("All %d partitions have leaders and both surviving brokers in sync.", state["partitions"])
        return True
    except (subprocess.SubprocessError, KeyError, ValueError):
        return False


def queued_for_clickhouse(lab: CompactData) -> bool:
    groups = ("group1", "clickhouse_events_json_recent")
    metrics = group_summary(lab.kafka("group", "describe", "--print-summary", *groups))
    if not all(name in metrics and metrics[name][1] == 0 and metrics[name][2] > 0 for name in groups):
        return False
    logger.info("ClickHouse offline. Kafka lag without consumers %s.", {name: metrics[name][2] for name in groups})
    return True


class CompactProbe(CompactApp):
    def check_origins(self, *, capture_down: str | None = None, dependency_down: str | None = None) -> bool:
        for host, address in self.origins.items():
            result = probe_origin(address, DOMAIN, compact=True, source_address=None)
            if (
                result["probe_error"]
                or result["http_status"] != (503 if dependency_down else 200)
                or result["postgres"] != int(dependency_down != "postgresql")
                or result["cache"] != int(dependency_down != "redis")
                or result["frontend"] != 1
                or result["capture"] != int(host != capture_down)
                or (host == capture_down and result["capture_http_status"] not in {502, 503, 504})
            ):
                logger.warning("Unexpected origin health on %s %s.", host, result)
                return False
        return True

    def healthy(self) -> bool:
        ready = True
        for host, check in self.lab.checks.items():
            metrics = check.collect()
            failed = {name: record for name, record in metrics.items() if record.get("ok") != 1}
            pending = pending_offsets(self.lab, metrics.get("consumers", {}))
            if failed or pending:
                ready = False
                logger.warning("Waiting for %s. Failed checks %s, pending offsets %s.", host, list(failed), pending)
            else:
                logger.info("Checks passed on %s %s.", host, ", ".join(metrics))
        return ready

    def route(self, only: str | None) -> None:
        self.compose(
            "exec",
            "-T",
            "lab-lb",
            "caddy",
            "reload",
            "--config",
            "-",
            "--adapter",
            "caddyfile",
            data=compact_balancer(only),
        )

    def capture_outage(self, host: str, window: CaptureWindow, *, abrupt: bool) -> None:
        primary = PREFIXES[host] + "capture"
        survivor = next(iter(PRIMARIES - {primary + ":3000"}))

        def outage() -> None:
            self.compose("stop", "-t", "0" if abrupt else "65", primary, timeout=95)
            if abrupt:
                code = self.compose("ps", "--all", "--format", "{{.ExitCode}}", primary).strip()
                if code != "137":
                    raise RuntimeError("The abrupt capture drill requires a forced exit.")
                logger.info("Confirmed forced exit of %s.", primary)
            if self.compose("ps", "--status", "running", "-q", primary).strip():
                raise RuntimeError("The selected primary is still running.")
            time.sleep(11)
            wait_for("Only the failed capture origin is unhealthy.", lambda: self.check_origins(capture_down=host), 20)

        try:

            def monitored() -> None:
                if not monitor_session(self, primary, outage, require_both=True):
                    raise RuntimeError("Both web origins must continue accepting the original session.")

            window.during(monitored)
            logger.info("Batches by capture process before rejoining %s.", dict(window.upstreams))
            if {window.send() for _ in range(6)} != {survivor}:
                raise RuntimeError("The load balancer did not remove the failed capture origin.")
            check_sdk_routes(window, {survivor})
            window.verify(self.lab)
            if not window.upstreams[primary + "-standby:3000"]:
                raise RuntimeError("No batch reached the local standby during failure detection.")
        finally:
            self.compose("start", primary)
            wait_for("Both capture primaries serve again.", lambda: {window.send() for _ in range(4)} == PRIMARIES, 120)

    def baseline(self, window: CaptureWindow, token: str, batches: int) -> None:
        marker = uuid4()
        probe_scheduler(self, "seed", marker)
        try:
            check_layout(self.lab)
            check_sdk_routes(window, PRIMARIES)
            before = self.lab.query(WRITE_LOG)
            started = time.monotonic()
            for _ in range(batches):
                window.send()
            logger.info("Sent %d additional events in %.2fs.", batches * 6, time.monotonic() - started)
            window.verify(self.lab)
            check_routes(self.lab, before, window)
            value, expected = self.write_and_check("app-1")
            self.check_both(value, expected)
            value, expected = self.write_and_check("app-2", expected)
            self.check_both(value, expected)
            export = start_export(self.pilot, self.lab, self.team, token)
            verify_download(self.pilot, export)
            check_analytics(self.pilot, self.team, token)
            probe_scheduler(self, "check", marker)
        finally:
            probe_scheduler(self, "clear", marker)

    def app_outage(self, host: str, window: CaptureWindow, token: str) -> None:
        survivor = next(name for name in PREFIXES if name != host)
        services = sorted(PREFIXES[host] + name for name in self.first)
        owner = self.assignment()
        if not owner:
            raise RuntimeError("Check the PersonHog assignment before maintenance.")
        value, expected = self.write_and_check(host)
        self.check_both(value, expected)
        logger.info("Draining %s. Current PersonHog owner %s.", host, owner)
        marker = uuid4()
        sdk = CaptureWindow(self.sdk_client, self.team, token)
        sdk.marker = window.marker

        def maintenance() -> None:
            nonlocal value, expected
            try:
                self.route(survivor)
                wait_for("The login reached only the surviving app.", lambda: self.session({survivor}), 30)
                self.compose("stop", *services, timeout=360)
                if self.compose("ps", "-q", "--status", "running", *services).strip():
                    raise RuntimeError("The selected application is still running.")
                wait_for("The surviving app owns the PersonHog lease.", lambda: self.assignment() == survivor)
                wait_for("All consumer groups switched to one member.", lambda: self.groups(1))
                if not self.session({survivor}):
                    raise RuntimeError("The login did not survive maintenance.")
                check_sdk_routes(sdk, {PREFIXES[survivor] + "capture:3000"})
                probe_scheduler(self, "seed", marker, host=survivor)
                try:
                    value, expected = self.write_and_check(survivor, expected)
                    if self.person(survivor, value, write=False) != expected:
                        raise RuntimeError("PersonHog returned a stale person on the surviving app.")
                    export = start_export(self.pilot, self.lab, self.team, token)
                    verify_download(self.pilot, export)
                    probe_scheduler(self, "check", marker, host=survivor)
                finally:
                    probe_scheduler(self, "clear", marker, host=survivor)
            finally:
                self.compose(
                    "up",
                    "--pull",
                    "never",
                    "--no-build",
                    "--no-recreate",
                    "--wait",
                    "--wait-timeout",
                    "300",
                    "-d",
                    *services,
                    timeout=360,
                )
                self.route(None)

        def monitored() -> None:
            if not monitor_session(self, host, maintenance):
                raise RuntimeError("A login request failed during application maintenance.")

        window.during(monitored)
        window.expected.update(sdk.expected)
        window.upstreams.update(sdk.upstreams)
        window.longest = max(window.longest, sdk.longest)
        wait_for("Both web origins rejoined.", lambda: self.session(set(PREFIXES)))
        self.check_both(value, expected)

    def kafka_host_outage(self, window: CaptureWindow) -> None:
        if not window.pilot.is_cluster_lab or self.lab.layout.brokers not in (1, 3):
            raise ValueError("Use the isolated compact Kafka host.")
        targets = [
            kafka_service(role, number)
            for number in range(1, self.lab.layout.brokers + 1)
            for role in ("broker", "controller")
        ]
        window.verify(self.lab)
        request_id, event_id = str(uuid4()), str(uuid4())
        person = f"queue-{event_id}"
        timestamp = datetime.now(UTC).isoformat(timespec="milliseconds")
        event = {
            "uuid": event_id,
            "event": f"pilot_handoff_{window.marker}",
            "timestamp": timestamp,
            "distinct_id": person,
            "properties": {"Region": "queue", "$process_person_profile": False},
        }

        def send(attempt: int) -> str:
            response = window.pilot.client.post(
                window.pilot.endpoint + "/i/v1/analytics/events",
                json={"created_at": timestamp, "batch": [event]},
                headers={
                    "Authorization": f"Bearer {window.token}",
                    "PostHog-Sdk-Info": "posthog-pilot/1.0",
                    "PostHog-Request-Id": request_id,
                    "PostHog-Request-Timestamp": datetime.now(UTC).isoformat(timespec="milliseconds"),
                    "PostHog-Attempt": str(attempt),
                },
                timeout=45,
                allow_redirects=False,
            )
            if response.status_code in (500, 502, 503, 504):
                return f"HTTP {response.status_code}"
            if response.status_code != 200:
                raise RuntimeError(f"Unexpected HTTP status {response.status_code} in the Kafka host drill.")
            result = response.json()["results"][event_id]["result"]
            if result == "retry" and not response.headers.get("Retry-After"):
                raise RuntimeError("Missing Retry-After on the v1 retry response.")
            return result

        try:
            self.lab.compose("stop", *targets, timeout=240)
            check_shutdown(self.lab.compose("ps", "--all", "--format", EXIT_FORMAT, *targets), set(targets))
            start = time.monotonic()
            result = send(1)
            if result not in {"retry", "HTTP 500", "HTTP 502", "HTTP 503", "HTTP 504"}:
                raise RuntimeError("The offline Kafka host must cause a retryable response.")
            logger.info(
                "All Kafka processes offline. Capture requested retry (%s) in %.2fs.", result, time.monotonic() - start
            )
        finally:
            self.lab.compose(
                "up",
                "--no-deps",
                "--pull",
                "never",
                "--no-build",
                "--no-recreate",
                "--wait",
                "--wait-timeout",
                "180",
                "-d",
                *targets,
                timeout=210,
            )
        wait_for("Both capture endpoints recovered after Kafka.", self.check_origins)
        wait_for("Consumers rejoined the recovered Kafka host.", lambda: self.groups(2), 180)
        if send(2) not in {"ok", "warning"}:
            raise RuntimeError("The original event was still unavailable on retry after Kafka recovery.")
        window.expected[event_id] = person
        logger.info("Retried the original request and event UUID after Kafka recovery.")

    def data_outage(self, scenario: str, window: CaptureWindow, token: str) -> None:
        targets = [scenario]
        previous = None
        original = self.lab.probe_node
        replica_outage = scenario in ("ch-1", "ch-2")
        deferred = scenario in ("postgresql", "redis", "ch-backlog")
        if scenario == "ch-backlog":
            if self.lab.replicas != {"ch-1"}:
                raise ValueError("Queue events with the single ClickHouse replica offline only in a five-host lab.")
            targets = ["clickhouse-1", "clickhouse-stage-router-1"]
        elif replica_outage:
            if len(self.lab.replicas) != 2:
                raise ValueError("A ClickHouse maintenance drill needs two replicas.")
            targets = ["clickhouse-" + scenario[-1], "clickhouse-stage-router-" + scenario[-1]]
            self.lab.probe_node = 2 if scenario == "ch-1" else 1
        elif scenario.startswith("kafka-") and self.lab.layout.brokers != 3:
            raise ValueError("A Kafka process outage requires the three-broker configuration.")
        elif scenario == "kafka-controller":
            previous = self.lab.controller_leader()
            targets = [kafka_service("controller", previous[0])]
        try:

            def outage() -> None:
                grace = 120 if targets[0].startswith("clickhouse-") else 90 if scenario == "postgresql" else 45
                self.lab.compose("stop", "-t", str(grace), *targets, timeout=grace * len(targets) + 30)
                check_shutdown(self.lab.compose("ps", "--all", "--format", EXIT_FORMAT, *targets), set(targets))
                time.sleep(9)
                if scenario in ("postgresql", "redis"):
                    wait_for(
                        f"Web health failed on {scenario} while both captures stayed ready.",
                        lambda: self.check_origins(dependency_down=scenario),
                        20,
                    )
                if scenario == "ch-backlog":
                    wait_for("Kafka held events for ClickHouse.", lambda: queued_for_clickhouse(self.lab), 90)
                if scenario.startswith("kafka-"):
                    wait_for(
                        "Kafka elected leaders on surviving processes.",
                        lambda: kafka_transition(self.lab, previous),
                        75,
                    )

            window.during(outage)
            if deferred:
                if {window.send() for _ in range(4)} != PRIMARIES:
                    raise RuntimeError(f"The {scenario} outage affected the capture target group.")
            else:
                if replica_outage:
                    before = self.lab.query(WRITE_LOG)
                    window.send()
                window.verify(self.lab)
                if replica_outage:
                    check_routes(self.lab, before, window, unavailable=scenario)
                check_analytics(self.pilot, self.team, token)
        finally:
            self.lab.compose(
                "up",
                "--no-deps",
                "--pull",
                "never",
                "--no-build",
                "--no-recreate",
                "--wait",
                "--wait-timeout",
                "180",
                "-d",
                *targets,
                timeout=210,
            )
            self.lab.probe_node = original

    def run(self, scenario: str, *, create: bool, exercise: bool, batches: int) -> None:
        if scenario not in SCENARIOS or (scenario not in ("baseline", "sdk") and not exercise):
            raise ValueError("Choose a lab scenario and confirm outages with --exercise-failover.")
        if not 1 <= batches <= 2000:
            raise ValueError("Use between 1 and 2,000 event batches.")
        before = arp_capacity()
        if before and before["entries"] * 10 >= before["limit"] * 9:
            raise RuntimeError("IPv4 neighbor capacity is low. Free lab resources before starting the drill.")
        wait_for("Both apps served the login page.", self.login_pages)
        self.team, token = self.pilot.login(create)
        wait_for("Both apps accepted the same session.", lambda: self.session(set(PREFIXES)))
        wait_for("Both app consumer groups are stable.", lambda: self.groups(2))
        wait_for("All data roles are healthy.", self.healthy, 180)
        capture = scenario.startswith(("capture-", "crash-"))
        if capture:
            self.route(None)
        window = CaptureWindow(self.guest, self.team, token, interval=0.12 if capture else 0.5)
        if {window.send() for _ in range(6)} != PRIMARIES:
            raise RuntimeError("Confirm both primary capture routes before the drill.")
        if scenario == "baseline" or scenario.startswith("app-"):
            self.pilot.capture(token, str(self.marker))
        restarts = processor_restarts(self, scenario) if scenario in ("postgresql", "kafka-host") else None
        if scenario == "baseline":
            self.baseline(window, token, batches)
        elif scenario == "sdk":
            check_sdk_routes(window, PRIMARIES)
        elif capture:
            self.capture_outage("app-" + scenario[-1], window, abrupt=scenario.startswith("crash-"))
        elif scenario == "kafka-host":
            self.kafka_host_outage(window)
        elif scenario.startswith("app-"):
            self.app_outage(scenario, window, token)
        else:
            self.data_outage(scenario, window, token)
        wait_for("Web and capture health checks passed on both origins.", self.check_origins)
        wait_for("Both app sessions work after the drill.", lambda: self.session(set(PREFIXES)))
        wait_for(
            "Both primary capture routes work after the drill.", lambda: {window.send() for _ in range(4)} == PRIMARIES
        )
        window.verify(self.lab)
        wait_for(
            f"Verified each UUID and person on all event table replicas ({len(self.lab.replicas)} per table).",
            lambda: replicated(self.lab, window),
        )
        if scenario in ("postgresql", "redis", "ch-backlog", "kafka-host"):
            check_analytics(self.pilot, self.team, token)
        wait_for("Consumer groups recovered.", lambda: self.groups(2))
        wait_for("All data roles recovered and consumers caught up.", self.healthy, 240)
        if restarts is not None:
            check_processor_recovery(restarts, processor_restarts(self, scenario), scenario)
        after = arp_capacity()
        if before and (not after or not after["ok"] or after["overflows_total"] != before["overflows_total"]):
            raise RuntimeError("The neighbor table overflowed or its counters changed during the drill.")
        logger.info("IPv4 neighbors before and after the drill %s %s.", before, after)
        logger.info(
            "PASS %s, verified %d events, failed batches %d, slowest batch %.3fs, routes %s.",
            scenario,
            len(window.expected),
            window.rejected,
            window.longest,
            dict(window.upstreams),
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--sudo", action="store_true")
    parser.add_argument("--create-admin", action="store_true")
    parser.add_argument("--scenario", choices=SCENARIOS, default="baseline")
    parser.add_argument("--exercise-failover", action="store_true")
    parser.add_argument("--batches", type=int, default=100)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    CompactProbe(args.directory, args.project, args.sudo).run(
        args.scenario, create=args.create_admin, exercise=args.exercise_failover, batches=args.batches
    )


if __name__ == "__main__":
    main()

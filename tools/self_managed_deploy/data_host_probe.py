"""Exercise the loss of a complete data service group in a dual-application lab."""

import json
import time
import logging
import argparse
import ipaddress
import subprocess
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from threading import Event
from uuid import UUID, uuid4

from tools.self_managed_deploy.analytics_probe import check_analytics
from tools.self_managed_deploy.app_probe import ORIGINS, AppProbe, monitor_session
from tools.self_managed_deploy.cluster_probe import EVENT_TOPIC, PARTITIONS, WRITE_LOG, wait_for
from tools.self_managed_deploy.cohort_probe import checkpoint_reader
from tools.self_managed_deploy.event_probe import CaptureWindow
from tools.self_managed_deploy.export_probe import start_export, verify_download
from tools.self_managed_deploy.personhog_health import PersonHogSession, read_session
from tools.self_managed_deploy.restore_probe import RestoreProbe
from tools.self_managed_deploy.scheduler_probe import probe_scheduler
from tools.self_managed_deploy.state_probe import CACHES, NODES, CacheProbe, PostgresProbe
from tools.self_managed_deploy.topology import CLICKHOUSE_NODE_SERVICES, data_roles

logger = logging.getLogger(__name__)


def data_services(config: dict, node: int, *, paired_shard: bool = False) -> list[str]:
    if node not in NODES:
        raise ValueError("Select one of the three data nodes.")
    targets = {node: tuple(data_roles(kraft="kafka-broker-1" in config["services"]))}
    if paired_shard:
        targets[node + 3] = CLICKHOUSE_NODE_SERVICES
    names: set[str] = set()
    for index, roles in targets.items():
        expected = {f"{name}-{index}" for name in roles}
        actual = {
            name
            for name, svc in config["services"].items()
            if svc.get("network_mode") == f"service:node-{index}" and "init" not in svc.get("profiles", [])
        }
        if actual != expected:
            raise ValueError("Expected a complete, isolated group of data services.")
        names.update(expected)
    return sorted(names)


class DataHostProbe:
    def __init__(self, app: AppProbe, directory: Path, node: int, *, paired_shard: bool = False):
        self.app = app
        self.lab = app.lab
        self.services = data_services(
            json.loads((directory / "compose.json").read_text()), node, paired_shard=paired_shard
        )
        self.offline = {f"node-{i}" for i in range(1, 7) if f"clickhouse-{i}" in self.services}
        self.node = node
        self.live = tuple(n for n in NODES if n != node)
        self.client = 2 if node != 2 else 3
        self.lab.probe_node = self.client
        self.pg = PostgresProbe(self.lab, app.hosts)
        self.pg.client = self.client
        self.caches = [CacheProbe(self.lab, app.hosts, role) for role in CACHES]
        self.last: dict[str, str] = {}

    def app_processes(self) -> dict[str, str]:
        expected = self.app.first | {"second-" + name for name in self.app.first} | {"lab-lb"}
        ids = self.app.compose("ps", "--all", "-q").splitlines()
        if len(ids) != len(expected):
            raise RuntimeError("Expected both complete app stacks and their load balancer.")
        lines = subprocess.check_output(
            [
                *self.app.docker,
                "inspect",
                "--type",
                "container",
                "--format",
                '{{index .Config.Labels "com.docker.compose.service"}} {{.State.Status}} {{.Id}} {{.RestartCount}} {{.State.StartedAt}}',
                *ids,
            ],
            text=True,
            timeout=30,
        )
        processes = {}
        for line in lines.splitlines():
            name, state, process = line.split(maxsplit=2)
            if state != "running" or name in processes:
                raise RuntimeError(f"Expected one running container for {name}.")
            processes[name] = process
        if set(processes) != expected:
            raise RuntimeError("The lab application service list changed.")
        return processes

    def check_processes(self, baseline: dict[str, str]) -> None:
        current = self.app_processes()
        changed = sorted(name for name, identity in baseline.items() if current.get(name) != identity)
        if changed:
            raise RuntimeError(
                f"Application containers restarted or changed during the data outage: {', '.join(changed)}"
            )
        logger.info("All %d application containers kept running.", len(current))

    def healthy(self) -> bool:
        rows = self.lab.compose(
            "--profile", "temporal", "ps", "--all", "--format", "{{.Service}} {{.State}} {{.Health}}", *self.services
        )
        return set(rows.splitlines()) == {f"{name} running healthy" for name in self.services}

    def personhog(self, previous: PersonHogSession | None = None) -> PersonHogSession:
        def execute(service: str, *args: str) -> str:
            return self.lab.compose("exec", "-T", f"{service}-{self.client}", *args)

        session = read_session(execute)
        if previous is not None and session != previous:
            raise RuntimeError("PersonHog lost its active leader lease during the data outage.")
        logger.info("Both routers and leaders are registered. PersonHog owner is app-%d.", session.owner)
        return session

    @contextmanager
    def strong_reads(self, value: UUID, expected: dict) -> Iterator[None]:
        stop = Event()

        def read(host: str) -> bool:
            calls = failures = 0
            longest = 0.0
            while True:
                started = time.monotonic()
                try:
                    if self.app.person(host, value, write=False) != expected:
                        raise RuntimeError("Unexpected person or version.")
                except (OSError, subprocess.SubprocessError, RuntimeError, ValueError) as error:
                    failures += 1
                    logger.warning("Strong read failed on %s (%s).", host, type(error).__name__)
                calls += 1
                longest = max(longest, time.monotonic() - started)
                if stop.wait(1):
                    break
            logger.info("%s strong reads %d/%d, slowest %.2fs.", host, calls - failures, calls, longest)
            return failures == 0

        with ThreadPoolExecutor(max_workers=len(ORIGINS)) as pool:
            jobs = [pool.submit(read, host) for host in ORIGINS]
            try:
                yield
            finally:
                stop.set()
        if not all(job.result() for job in jobs):
            raise RuntimeError("PersonHog failed a strong read during the data host transition.")

    def log_leaders(self) -> None:
        topics = {"personhog_updates": 1, EVENT_TOPIC: PARTITIONS}
        metadata = json.loads(self.lab.kafka("topic", "describe", *topics, "-p", "--format", "json"))
        if sorted(item["summary"]["name"] for item in metadata) != sorted(topics):
            raise RuntimeError("Missing Kafka topic metadata.")
        for item in metadata:
            name = item["summary"]["name"]
            partitions = item["partitions"]
            if sorted(p["partition"] for p in partitions) != list(range(topics[name])) or any(
                len(set(p["replicas"])) != 3 or p["leader"] not in p["replicas"] for p in partitions
            ):
                raise RuntimeError(f"Expected a leader and three assigned replicas per partition on {name}.")
            for p in partitions:
                logger.info("%s partition %d leader %d epoch %d.", name, p["partition"], p["leader"], p["epoch"])

    def state(self) -> None:
        wait_for("Kafka and ClickHouse healthy.", self.lab.healthy, 180)
        wait_for("Both PostgreSQL standbys streaming.", self.pg.healthy, 180)
        for cache in self.caches:
            wait_for(f"All {cache.role} replicas ready.", cache.healthy, 180)
            cache.verify_persistence()
        self.lab.check_topology()
        self.lab.wait_for_routes()
        self.log_leaders()
        logger.info(
            "PostgreSQL primary %s. Cache primaries %s.",
            self.pg.primary(),
            [cache.master(self.client) for cache in self.caches],
        )
        wait_for("Both applications have stable consumer groups.", lambda: self.app.groups(2))
        wait_for("Both app origins served the login page.", self.app.login_pages)

    def all_replicated(self, nodes: tuple[int, ...]) -> bool:
        return all(
            cache.cli(n, "local", "GET", cache.key) == self.last[cache.role] for cache in self.caches for n in nodes
        )

    def cache_write(self, cache: CacheProbe, value: str) -> bool:
        if cache.cli(self.client, cache.router, "SET", cache.key, value, "EX", "1800") != "OK":
            return False
        self.last[cache.role] = value
        return True

    def stop_and_wait_for_primary(self) -> None:
        self.lab.compose("--profile", "temporal", "stop", "-t", "45", *self.services, timeout=240)
        if self.lab.compose("--profile", "temporal", "ps", "--status", "running", "-q", *self.services).strip():
            raise RuntimeError("At least one selected data service is still running.")
        wait_for(
            "The two remaining nodes have elected primaries and preserved the initial markers.",
            self.ready_for_writes,
            180,
        )

    def recover(self) -> None:
        logger.info("Restoring data-%s.", self.node)
        self.lab.compose("--profile", "temporal", "start", *self.services, timeout=260)
        wait_for("All data services restarted.", self.healthy, 260)
        self.state()
        wait_for("All caches replicated the last acknowledged marker.", lambda: self.all_replicated(NODES))
        wait_for("Both origins accepted the original session again.", lambda: self.app.session(set(ORIGINS)))

    def surviving_groups(self) -> bool:
        brokers = self.lab.brokers
        addresses = brokers.split(",")
        self.lab.brokers = ",".join(addresses[node - 1] for node in self.live)
        try:
            return self.app.groups(2)
        except subprocess.CalledProcessError as error:
            logger.warning("Could not read consumer group state during failover (exit %d).", error.returncode)
            return False
        finally:
            self.lab.brokers = brokers

    def ready_for_writes(self) -> bool:
        if self.pg.primary() not in self.live:
            return False
        return all(
            (leader := cache.master(self.client)) in self.live
            and all(cache.master(n) == leader for n in self.live)
            and cache.cli(self.client, cache.router, "GET", cache.key) == self.last[cache.role]
            for cache in self.caches
        )

    @contextmanager
    def scheduled_outage(self, marker: UUID) -> Iterator[None]:
        probe_scheduler(self.app, "seed", marker)
        try:
            try:
                yield
                probe_scheduler(self.app, "check", marker)
            finally:
                self.recover()
            probe_scheduler(self.app, "check", marker)
        finally:
            probe_scheduler(self.app, "clear", marker)

    def exercise(self, failover: bool, *, analytics: bool = False) -> None:
        if failover:
            self.lab.require_stage_routers()
        wait_for("All selected services are healthy.", self.healthy)
        self.state()
        self.app.team, token = self.app.pilot.login(False)
        self.app.local_services()
        if not self.app.session(set(ORIGINS)):
            raise RuntimeError("Both origins must accept the same login.")
        self.app.pilot.capture(token, str(self.app.marker))
        value, person = self.app.write_and_check("app-1")
        self.app.check_both(value, person)
        RestoreProbe(self.lab, self.pg).exercise()
        if not failover:
            if analytics:
                check_analytics(self.app.pilot, self.app.team, token)
            return
        for cache in self.caches:
            if not self.cache_write(cache, "before"):
                raise RuntimeError(f"{cache.role} rejected the routed write.")
        wait_for("All cache nodes confirmed the initial marker.", lambda: self.all_replicated(NODES))
        if (
            not self.healthy()
            or not self.pg.healthy()
            or not self.lab.healthy()
            or not all(cache.healthy() for cache in self.caches)
        ):
            raise RuntimeError("The lab changed during preflight.")
        processes = self.app_processes()
        session = self.personhog()
        checkpoint = checkpoint_reader(self.lab, self.client, self.app.first, self.app.compose)
        logger.info("Stopping %d services on %s.", len(self.services), sorted(self.offline))
        started = time.monotonic()
        run = uuid4()
        capture = CaptureWindow(self.app.guest, self.app.team, token)
        with ExitStack() as recovery, self.scheduled_outage(run):
            with self.strong_reads(value, person):
                continuous = monitor_session(
                    self.app, f"data-{self.node} shutdown", lambda: capture.during(self.stop_and_wait_for_primary)
                )
                for cache in self.caches:
                    wait_for(
                        f"Confirmed a new routed write to {cache.role}.",
                        lambda cache=cache: self.cache_write(cache, "after"),
                        75,
                    )
                wait_for("Both surviving nodes contain the new values.", lambda: self.all_replicated(self.live))
                if not self.app.session(set(ORIGINS)):
                    raise RuntimeError("The original login did not survive the data outage.")
                logger.info("Confirmed cache writes and authenticated access after %.1fs.", time.monotonic() - started)
                self.log_leaders()
                capture.verify(self.lab)
                self.app.check_both(value, person)
            self.personhog(session)
            new_value = uuid4()
            updated = self.app.person("app-2", new_value, write=True)
            if not updated or updated["person"] != person["person"] or updated["version"] <= person["version"]:
                raise RuntimeError("PersonHog did not preserve the original person and advance its version.")
            self.app.check_both(new_value, updated)
            recovery.enter_context(self.strong_reads(new_value, updated))
            previous = checkpoint() if checkpoint else None
            before = self.lab.query(WRITE_LOG)
            expected = self.lab.send(run)
            wait_for(
                "Distributed queries returned every Kafka event once.", lambda: self.lab.verify_reads(run, expected)
            )
            self.lab.verify_routing(run, expected, before, self.offline)
            self.app.local_services()
            self.app.pilot.check_project(self.app.team, token, replay=True, flags=True)
            if analytics:
                check_analytics(self.app.pilot, self.app.team, token)
            export = start_export(self.app.pilot, self.lab, self.app.team, token)
            verify_download(self.app.pilot, export)
            wait_for("Both apps are members of each monitored consumer group.", self.surviving_groups, 60)
            if checkpoint and previous is not None:
                wait_for(
                    "The same cohort processor uploaded a checkpoint during the outage.",
                    lambda: checkpoint() > previous,
                    140,
                )
            self.personhog(session)
            self.check_processes(processes)
        wait_for(
            "The three PostgreSQL nodes have the new person version.", lambda: self.app.persisted(new_value, updated)
        )
        wait_for("Both shards agree across all replicas.", lambda: self.lab.verify_copies(run, expected))
        if not self.lab.verify_reads(run, expected):
            raise RuntimeError("Distributed reads changed after recovery.")
        capture.verify(self.lab, replicas=True)
        self.app.check_both(new_value, updated)
        verify_download(self.app.pilot, export)
        self.personhog(session)
        self.check_processes(processes)
        if not continuous:
            raise RuntimeError("Session reads failed during data host shutdown.")
        logger.info("Passed data-%d outage and recovery in %.1fs.", self.node, time.monotonic() - started)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--project", default="posthog-cluster-lab")
    parser.add_argument("--node", type=int, choices=NODES, required=True)
    parser.add_argument("--lab-address", required=True, type=ipaddress.IPv4Address)
    parser.add_argument("--sudo", action="store_true")
    parser.add_argument(
        "--exercise-failover", action="store_true", help="Stop and restart a full group of data services in the lab."
    )
    parser.add_argument(
        "--analytics", action="store_true", help="Compare seven project analytics results with 13 synthetic events."
    )
    parser.add_argument(
        "--paired-shard",
        action="store_true",
        help="Also stop the matching replica and staging router of the second shard.",
    )
    args = parser.parse_args()
    if args.paired_shard and not args.exercise_failover:
        parser.error("--paired-shard requires --exercise-failover.")
    app = AppProbe(args.directory, args.project, args.lab_address, args.sudo)
    DataHostProbe(app, args.directory, args.node, paired_shard=args.paired_shard).exercise(
        args.exercise_failover, analytics=args.analytics
    )


if __name__ == "__main__":
    main()

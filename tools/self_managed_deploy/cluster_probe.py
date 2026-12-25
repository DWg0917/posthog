"""Check the isolated, six-node cluster lab. Never point this at a live deployment."""

import re
import json
import time
import logging
import argparse
import subprocess
from collections import Counter, defaultdict
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from tools.self_managed_deploy.cluster_health import ROUTE_RECOVERY
from tools.self_managed_deploy.kraft import KRAFT_SERVICES
from tools.self_managed_deploy.kraft_health import kraft_health

logger = logging.getLogger(__name__)

EVENT_TOPIC = "clickhouse_events_json"
PROBE_TEAM_ID = 2_000_000_001
PARTITIONS = 6
ROWS = 60
REPLICA_TABLES = ("sharded_events", "sharded_events_recent", "sharded_events_json_recent")
READ_TABLES = ("events", "events_recent", "events_json_recent")

PRIMARY = {"01": "node-1", "02": "node-4"}
READERS = {"01": {"node-2", "node-3"}, "02": {"node-5", "node-6"}}
WRITE_LOG = r"""
SELECT splitByChar('/', path)[4] AS shard, name,
    splitByChar('\n', value)[3] AS origin
FROM system.zookeeper
WHERE path IN ('/clickhouse/tables/01/posthog.events/log', '/clickhouse/tables/02/posthog.events/log')
  AND splitByChar('\n', value)[5] = 'get'
SETTINGS max_execution_time = 15
"""


def check_writers(before: list[dict], after: list[dict], stopped: set[str]) -> dict[str, set[str]]:
    previous = {(r["shard"], r["name"]) for r in before}
    writers: dict[str, set[str]] = defaultdict(set)
    for row in after:
        shard = row["shard"]
        if (shard, row["name"]) in previous:
            continue
        if shard not in PRIMARY or not row["origin"].startswith("source replica: "):
            raise RuntimeError("Unrecognized event replication log entry.")
        writers[shard].add(row["origin"].removeprefix("source replica: "))
    for shard, primary in PRIMARY.items():
        allowed = READERS[shard] - stopped if primary in stopped else {primary}
        if not writers[shard] or not writers[shard] <= allowed:
            raise RuntimeError(f"Unexpected event writers on shard {shard}: {sorted(writers[shard])}")
    return dict(writers)


def check_readers(rows: list[dict], expected: dict[str, str]) -> bool:
    if Counter((row["id"], row["person"]) for row in rows) != Counter(expected.items()):
        return False
    readers: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        readers[row["shard"]].add(row["replica"])
    return set(readers) == set(READERS) and all(
        len(observed) == 1 and observed <= READERS[shard] for shard, observed in readers.items()
    )


def make_batch(run: UUID) -> tuple[str, dict[str, str]]:
    timestamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
    expected = {}
    records = []
    for number in range(ROWS):
        event_id = str(uuid4())
        distinct_id = f"participant-{number}"
        expected[event_id] = distinct_id
        record = {
            "event": f"cluster_probe_{run.hex}",
            "uuid": event_id,
            "team_id": PROBE_TEAM_ID,
            "project_id": PROBE_TEAM_ID,
            "distinct_id": distinct_id,
            "person_id": str(uuid4()),
            "timestamp": timestamp,
            "created_at": timestamp,
            "properties": json.dumps({"sequence": number}),
            "person_properties": "{}",
            **{f"group{i}_properties": "{}" for i in range(5)},
        }
        records.append(f"{number % PARTITIONS}:{json.dumps(record)}\n")
    return "".join(records), expected


def check_replicas(rows: list[dict], expected: dict[str, str]) -> bool:
    by_shard: dict[str, dict[str, list[tuple[str, str]]]] = defaultdict(lambda: defaultdict(list))
    for row in rows:
        by_shard[row["shard"]][row["replica"]].append((row["id"], row["person"]))
    if len(by_shard) != 2:
        return False
    combined = []
    for replicas in by_shard.values():
        if len(replicas) != 3:
            return False
        reference = next(iter(replicas.values()))
        if any(Counter(replica) != Counter(reference) for replica in replicas.values()):
            return False
        combined.extend(reference)
    return Counter(combined) == Counter(expected.items())


def wait_for(message: str, predicate: Callable[[], bool], timeout: int = 150) -> None:
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            logger.info(message)
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {message}")
        time.sleep(2)


class Lab:
    def __init__(self, directory: Path, project: str, sudo: bool):
        self.directory = directory.resolve()
        path = self.directory / "compose.json"
        config = json.loads(path.read_text())
        if not re.fullmatch(r"posthog-cluster-lab[0-9]*", project) or config["name"] != "posthog-cluster-lab":
            raise ValueError("Use a dedicated cluster lab project.")
        services = config["services"]
        network = config["networks"]["default"]
        if not network.get("internal") or any(
            service.get("ports") or service.get("network_mode") == "host" for service in services.values()
        ):
            raise ValueError("The lab must be isolated and have no published ports.")
        self.docker = ["sudo", "-n"] if sudo else []
        self.docker += ["docker", "compose", "-p", project, "-f", str(path)]
        messaging = {
            name for name in services if any(name.startswith(role + "-") for role in (*KRAFT_SERVICES, "redpanda"))
        }
        self.kraft = any(not name.startswith("redpanda-") for name in messaging)
        roles = KRAFT_SERVICES if self.kraft else ("redpanda",)
        expected = {f"{role}-{i}": f"service:node-{i}" for role in roles for i in range(1, 4)}
        if {name: services[name].get("network_mode") for name in messaging} != expected:
            raise ValueError("Expected one complete Kafka backend on the first three lab nodes.")
        self.controller = services["kafka-controller-1"]["environment"] if self.kraft else None
        self.probe_node = 2
        self.brokers = services["kafka-init"]["environment"]["KAFKA_HOSTS"]
        addresses = [services[f"node-{i}"]["networks"]["default"]["ipv4_address"] for i in range(1, 4)]
        if self.brokers != ",".join(f"{address}:9092" for address in addresses):
            raise ValueError("Unexpected broker addresses for this lab.")

    def compose(self, *args: str, data: str | None = None, timeout: int = 90) -> str:
        return subprocess.run(
            [*self.docker, *args], input=data, text=True, stdout=subprocess.PIPE, check=True, timeout=timeout
        ).stdout

    def require_stage_routers(self) -> None:
        names = [f"clickhouse-stage-router-{node}" for node in range(1, 7)]
        rows = self.compose("ps", "--all", "--format", "{{.Service}} {{.State}} {{.Health}}", *names)
        if sorted(rows.splitlines()) != [f"{name} running healthy" for name in names]:
            raise RuntimeError(
                "File exports need a healthy staging router on each ClickHouse node. "
                "Run cluster_lab --start-base with the lab project and check the six routers."
            )

    @property
    def kafka_client(self) -> str:
        return "kafka-client" if self.kraft else "redpanda"

    def kafka(self, *args: str, data: str | None = None) -> str:
        return self.compose(
            "exec",
            "-T",
            f"{self.kafka_client}-{self.probe_node}",
            "rpk",
            "-X",
            f"brokers={self.brokers}",
            *args,
            data=data,
        )

    def query(self, sql: str, run: UUID | None = None, *, coordinator: int | None = None) -> list[dict]:
        params = (
            [] if run is None else [f"--param_event=cluster_probe_{run.hex}", f"--param_probe_team={PROBE_TEAM_ID}"]
        )
        output = self.compose(
            "exec",
            "-T",
            f"clickhouse-{coordinator if coordinator is not None else self.probe_node}",
            "clickhouse-client",
            *params,
            "--format",
            "JSONEachRow",
            "--query",
            sql,
        )
        return [json.loads(line) for line in output.splitlines()]

    def kafka_healthy(self) -> bool:
        if self.controller is not None:

            def execute(service: str, *args: str) -> str:
                return self.compose("exec", "-T", f"{service}-{self.probe_node}", *args, timeout=25)

            try:
                topics, state = kraft_health(execute, self.brokers, self.controller)
            except subprocess.SubprocessError:
                return False
            return state["ok"] == 1 and topics.get(EVENT_TOPIC) == PARTITIONS
        try:
            output = self.kafka("cluster", "health", "-X", "admin.hosts=127.0.0.1:9644", "--format", "json")
        except subprocess.CalledProcessError as exc:
            if exc.returncode != 10 or not exc.stdout:
                raise
            try:
                status = json.loads(exc.stdout)
            except json.JSONDecodeError:
                raise exc from None
            if isinstance(status, dict) and status.get("is_healthy") is False:
                return False
            raise
        status = json.loads(output)
        return status["is_healthy"] is True and len(set(status["all_nodes"])) == 3

    def healthy(self) -> bool:
        if not self.kafka_healthy():
            return False
        replicas = self.query(
            "SELECT hostName() AS host, table, active_replicas, is_readonly "
            "FROM clusterAllReplicas('posthog_migrations', system.replicas) "
            "WHERE database = 'posthog' AND table IN ('sharded_events','sharded_events_recent','sharded_events_json_recent')"
        )
        return len(replicas) == 18 and all(row["active_replicas"] == 3 and not row["is_readonly"] for row in replicas)

    def send(self, run: UUID) -> dict[str, str]:
        records, expected = make_batch(run)
        output = self.kafka(
            "topic",
            "produce",
            EVENT_TOPIC,
            "--acks",
            "-1",
            "--partition",
            "0",
            "--format",
            r"%p:%v\n",
            "--output-format",
            r"%p\n",
            "--delivery-timeout",
            "45s",
            data=records,
        )
        if Counter(output.splitlines()) != Counter(str(i % PARTITIONS) for i in range(ROWS)):
            raise RuntimeError("Kafka acknowledgment count or partition mismatch")
        return expected

    def verify_reads(self, run: UUID, expected: dict[str, str]) -> bool:
        for table in READ_TABLES:
            rows = self.query(
                f"SELECT toString(uuid) AS id, distinct_id AS person FROM posthog.{table} "
                "WHERE team_id = {probe_team:UInt64} AND event = {event:String} SETTINGS skip_unavailable_shards = 0",
                run,
            )
            if Counter((row["id"], row["person"]) for row in rows) != Counter(expected.items()):
                return False
        return True

    def verify_copies(self, run: UUID, expected: dict[str, str]) -> bool:
        for table in REPLICA_TABLES:
            rows = self.query(
                "SELECT getMacro('shard') AS shard, hostName() AS replica, toString(uuid) AS id, distinct_id AS person "
                f"FROM clusterAllReplicas('posthog_migrations',posthog.{table}) "
                "WHERE team_id = {probe_team:UInt64} AND event = {event:String} SETTINGS skip_unavailable_shards = 0",
                run,
            )
            if not check_replicas(rows, expected):
                return False
        return True

    def verify_routing(self, run: UUID, expected: dict[str, str], before: list[dict], stopped: set[str]) -> None:
        writers = check_writers(before, self.query(WRITE_LOG), stopped)
        coordinators = 0
        for number in range(1, 7):
            if f"node-{number}" in stopped:
                continue
            rows = self.query(
                "SELECT getMacro('shard') AS shard, getMacro('replica') AS replica, "
                "toString(uuid) AS id, distinct_id AS person FROM posthog.events "
                "WHERE team_id = {probe_team:UInt64} AND event = {event:String} SETTINGS skip_unavailable_shards = 0",
                run,
                coordinator=number,
            )
            if any(row["replica"] in stopped for row in rows) or not check_readers(rows, expected):
                raise RuntimeError(f"Unexpected distributed event reads via clickhouse-{number}.")
            coordinators += 1
        logger.info("Verified event writers %s and read replicas via %s coordinators.", writers, coordinators)

    def check_topology(self) -> None:
        topics = json.loads(self.kafka("topic", "list", "--format", "json"))
        counts = {topic["name"]: topic["partitions"] for topic in topics}
        if any(topic["replicas"] != 3 for topic in topics) or counts.get(EVENT_TOPIC) != PARTITIONS:
            raise RuntimeError("Expected three replicas for every topic and six event partitions.")
        rows = self.query(
            "SELECT hostName() AS host, name, engine_full FROM clusterAllReplicas('posthog_migrations',system.tables) "
            "WHERE database = 'posthog' AND name IN ('events','writable_events','events_json','writable_events_json',"
            "'events_json_table_mv','sharded_events_json','kafka_events_json_native_json')"
        )
        if len(rows) != 12 or len({row["host"] for row in rows}) != 6:
            raise RuntimeError("The single-write event layout is missing or extra native JSON objects were created.")
        engines = {"events": "posthog", "writable_events": "posthog_writable"}
        for row in rows:
            name = row["name"]
            if name not in engines or not row["engine_full"].startswith(f"Distributed('{engines[name]}',"):
                raise RuntimeError(f"Unexpected routing for {name} on {row['host']}")
        logger.info(f"Verified {len(topics)} replicated topics and the event layout on six nodes.")

    def wait_for_routes(self) -> None:
        expected = {(shard, member) for shard, primary in PRIMARY.items() for member in {primary, *READERS[shard]}}
        deadline = time.monotonic() + 660
        while True:
            rows = self.query(ROUTE_RECOVERY)
            if (
                len(rows) != len(expected)
                or {(r["shard"], r["replica"]) for r in rows} != expected
                or any(int(r["routes"]) != len(expected) for r in rows)
            ):
                raise RuntimeError("The lab does not have all six preferred routes on every coordinator.")
            affected = sum(int(r["recovering"]) for r in rows)
            delay = max(int(r["delay_seconds"]) for r in rows)
            if not affected and not delay:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("ClickHouse coordinators still report errors on preferred routes.")
            logger.info("Waiting for %s preferred routes to recover, estimated delay %ss.", affected, delay)
            time.sleep(min(max(delay, 2), 20, remaining))

    def controller_leader(self) -> tuple[int, int]:
        status = self.compose(
            "exec",
            "-T",
            f"kafka-broker-{self.probe_node}",
            "/opt/kafka/bin/kafka-metadata-quorum.sh",
            "--bootstrap-server",
            self.brokers,
            "describe",
            "--status",
            timeout=25,
        )
        fields = dict(re.findall(r"(?m)^(LeaderId|LeaderEpoch):[ \t]+(\d+)", status))
        leader = int(fields["LeaderId"]) - 1000
        if leader not in (1, 2, 3):
            raise RuntimeError("Unexpected Kafka controller in the lab.")
        return leader, int(fields["LeaderEpoch"])

    def faults(self) -> tuple[str, ...]:
        brokers = ("kafka-broker-1", "active-controller") if self.kraft else ("redpanda-1",)
        return (*brokers, "clickhouse-1", "clickhouse-4")

    def exercise(self, service: str | None = None) -> None:
        if service is not None and service not in self.faults():
            raise ValueError("Unsupported lab fault")
        run = uuid4()
        label = f"without {service}" if service else "baseline"
        wait_for("Cluster ready", self.healthy)
        self.wait_for_routes()
        previous = None
        if service == "active-controller":
            previous = self.controller_leader()
            service = f"kafka-controller-{previous[0]}"
        start = time.monotonic()
        try:
            if service:
                self.compose("stop", "-t", "40", service)
                if self.compose("ps", "--status", "running", "-q", service).strip():
                    raise RuntimeError(f"{service} is still running")
            if previous:
                old_node, old_epoch = previous

                def transferred() -> bool:
                    try:
                        leader, epoch = self.controller_leader()
                    except (subprocess.SubprocessError, KeyError):
                        return False
                    if old_node == leader or epoch <= old_epoch:
                        return False
                    logger.info("Kafka controller moved from node %d to %d at epoch %d.", old_node, leader, epoch)
                    return True

                wait_for("Elected a different Kafka controller.", transferred, 60)
            before = self.query(WRITE_LOG)
            expected = self.send(run)
            wait_for(
                f"{ROWS} unique events read from all three tables {label}", lambda: self.verify_reads(run, expected)
            )
            stopped = (
                {service.replace("clickhouse-", "node-")} if service and service.startswith("clickhouse-") else set()
            )
            self.verify_routing(run, expected, before, stopped)
        finally:
            if service:
                self.compose("start", service)
                wait_for(
                    f"{service} recovered",
                    lambda: self.compose("ps", "--format", "{{.Health}}", service).strip() == "healthy",
                )
        wait_for("All replicas active", self.healthy)
        wait_for("Verified all three replicas of both shards per table", lambda: self.verify_copies(run, expected))
        if service:
            self.wait_for_routes()
        if not self.verify_reads(run, expected):
            raise RuntimeError("Distributed reads changed after recovery.")
        logger.info(f"Passed {label} in {time.monotonic() - start:.1f}s, run {run.hex}")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--project", default="posthog-cluster-lab")
    parser.add_argument("--sudo", action="store_true", help="Use sudo -n for Docker.")
    parser.add_argument("--exercise-failover", action="store_true", help="Stop and restart individual lab containers.")
    args = parser.parse_args()
    lab = Lab(args.directory, args.project, args.sudo)
    lab.check_topology()
    lab.exercise()
    if args.exercise_failover:
        for service in lab.faults():
            lab.exercise(service)


if __name__ == "__main__":
    main()

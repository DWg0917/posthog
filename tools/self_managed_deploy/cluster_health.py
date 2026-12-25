"""Read-only deployment checks. Emit fixed metric names and numeric values only."""

import re
import sys
import json
import subprocess
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from tools.self_managed_deploy.cohort_health import check_backfills, check_cohorts
from tools.self_managed_deploy.data_services import _valid_node_address
from tools.self_managed_deploy.kraft import KRAFT_SERVICES
from tools.self_managed_deploy.kraft_health import kraft_health
from tools.self_managed_deploy.personhog_health import read_session
from tools.self_managed_deploy.reader import Reader, check_readers, expected_reader_hosts

CACHES = ("redis", "flags-redis", "valkey")
GROUPS = (
    "cdp-cohort-membership-consumer",
    "cdp-cohort-membership-trigger-consumer",
    "personhog-writer",
    "personhog-changelog-relay",
    "session-recordings-blob-v2",
    "ingestion-logs",
    "ingestion-traces",
    "ingestion-metrics",
    "property-defs-rs",
    "property-defs-ai",
)
CLICKHOUSE_GROUPS = (
    "group1",
    "clickhouse_log_entries",
    "clickhouse_tophog",
    "clickhouse_hog_invocation_results",
    "clickhouse-logs-avro-new",
    "clickhouse-traces-avro",
    "clickhouse-metrics-avro4",
)
SIGNAL_TOPICS = (
    "logs_ingestion",
    "clickhouse_logs",
    "ingestion-traces",
    "clickhouse_traces",
    "metrics_ingestion",
    "clickhouse_metrics",
)
REQUIRED = {"clickhouse", "redpanda", "etcd", "postgresql", "temporal", "zookeeper", "seaweedfs", *CACHES}
STORAGE_RULES = {
    "/": "",
    "/buckets/posthog-stage/batch-exports/": "2d",
    "/buckets/posthog-files/batch-exports/": "2d",
    "/buckets/posthog/session_recordings/30d/": "30d",
    "/buckets/posthog/session_recordings/90d/": "90d",
    "/buckets/posthog/session_recordings/6m/": "180d",
    "/buckets/posthog/session_recordings/1y/": "1y",
    "/buckets/posthog/session_recordings/5y/": "5y",
}
CACHE_STATUS = """
export REDISCLI_AUTH="$REDIS_PASSWORD" VALKEYCLI_AUTH="$REDIS_PASSWORD"
for address in "$@"; do
    "$REDIS_CLI_BIN" --raw -h "$address" -p "$REDIS_SENTINEL_PORT" SENTINEL CKQUORUM "$REDIS_SENTINEL_NAME"
    "$REDIS_CLI_BIN" --raw -h "$address" -p "$REDIS_SENTINEL_PORT" SENTINEL MASTER "$REDIS_SENTINEL_NAME"
    printf '\\n--info--\\n'
    "$REDIS_CLI_BIN" --raw -h "$address" -p "$REDIS_PORT" INFO all
    printf '\\n--end--\\n'
done
"""

REPLICAS = """
SELECT getMacro('shard') AS shard, getMacro('replica') AS replica, count() AS tables,
    countIf(active_replicas != total_replicas OR total_replicas < {copies}) AS unavailable,
    countIf(is_readonly OR is_session_expired) AS failed,
    countIf(table IN ('sharded_events','sharded_events_recent','sharded_events_json_recent')
            AND total_replicas = {copies}) AS event_tables,
    groupArrayIf((table, zookeeper_path, total_replicas), table IN ('logs34', 'trace_spans')) AS signal_storage,
    max(absolute_delay) AS lag, max(queue_size) AS queue,
    max(lost_part_count) AS max_lost, sum(parts_to_check) AS pending_checks,
    countIf(last_queue_update_exception != '') AS recorded_errors,
    countIf(zookeeper_exception != '' OR (last_queue_update_exception != '' AND (queue_size > 0
        OR (log_max_index > 0 AND log_pointer <= log_max_index)))) AS errors
FROM clusterAllReplicas('posthog_migrations',system.replicas)
WHERE database='posthog' GROUP BY shard, replica
"""
EVENT_ROUTES = r"""
SELECT getMacro('shard') AS shard, getMacro('replica') AS replica,
    groupArrayIf((name, multiIf(
        engine='MaterializedView', extract(create_table_query, ' TO ([A-Za-z0-9_.]+)'),
        engine='Distributed', replaceAll(splitByString(' SETTINGS ', engine_full)[1], ' ', ''),
        engine
    )), name IN ('kafka_logs_avro','kafka_trace_spans_avro','kafka_logs34_avro_mv','kafka_trace_spans_avro_mv',
                'writable_logs34','writable_trace_spans','logs_distributed','trace_spans_distributed')) AS signal_routes,
    countIf((engine='Kafka' AND (
                (name='kafka_app_metrics2' AND has(dependencies_table, 'app_metrics2_mv'))
             OR (name='kafka_log_entries_v3' AND has(dependencies_table, 'log_entries_v3_mv'))
             OR (name='kafka_tophog' AND has(dependencies_table, 'tophog_mv'))
             OR (name='kafka_hog_invocation_results' AND has(dependencies_table, 'hog_invocation_results_mv'))))
          OR (engine='MaterializedView' AND (name, extract(create_table_query, ' TO ([A-Za-z0-9_.]+)')) IN (
                ('app_metrics2_mv','posthog.writable_app_metrics2'),
                ('log_entries_v3_mv','posthog.writable_log_entries'),
                ('tophog_mv','posthog.writable_tophog'),
                ('hog_invocation_results_mv','posthog.hog_invocation_results_data')))) AS monitoring_routes,
    countIf(name IN ('kafka_app_metrics2_ws','app_metrics2_ws_mv','kafka_log_entries_ws',
                     'log_entries_ws_mv','kafka_tophog_ws','tophog_ws_mv')) AS redundant_routes,
    countIf(name IN ('events_json','sharded_events_json','writable_events_json',
                     'events_json_table_mv','kafka_events_json_native_json')) AS extra,
    countIf((name='sharded_query_log_archive_v3' AND engine='ReplicatedAggregatingMergeTree')
          OR (name='query_log_archive_v3_buffer' AND startsWith(replaceAll(engine_full, ' ', ''),
             'Buffer(\'posthog\',\'sharded_query_log_archive_v3\','))
          OR (name='ops_query_log_archive_v3_mv' AND engine='MaterializedView'
             AND target_database='posthog' AND target_table='writable_query_log_archive_v3')
          OR (name='writable_query_log_archive_v3' AND replaceAll(engine_full, ' ', '') =
             'Distributed(\'posthog_writable\',\'posthog\',\'query_log_archive_v3_buffer\',sipHash64(initial_query_id))')
          OR (name='query_log_archive' AND replaceAll(engine_full, ' ', '') =
             'Distributed(\'ops\',\'posthog\',\'sharded_query_log_archive_v3\')')) AS archive_routes,
    countIf((name='events' AND replaceAll(engine_full, ' ', '') =
             'Distributed(\'posthog\',\'posthog\',\'sharded_events\',sipHash64(distinct_id))')
          OR (name='writable_events' AND replaceAll(engine_full, ' ', '') =
             'Distributed(\'posthog_writable\',\'posthog\',\'sharded_events\',sipHash64(distinct_id))')
          OR (name='events_json_mv' AND engine='MaterializedView'
             AND target_database='posthog' AND target_table='writable_events')
          OR (name='kafka_events_json' AND engine='Kafka' AND has(dependencies_table, 'events_json_mv'))
          OR (name IN ('events_recent','events_json_recent') AND replaceAll(engine_full, ' ', '') = concat(
             'Distributed(\'posthog_primary_replica\',\'posthog\',\'sharded_', name, '\',sipHash64(distinct_id))'))) AS routes
FROM clusterAllReplicas('posthog_migrations',system.tables)
WHERE database='posthog' GROUP BY shard, replica
"""
ROUTE_RECOVERY = """
SELECT getMacro('shard') AS shard, getMacro('replica') AS replica, count() AS routes,
       countIf(errors_count > 0) AS recovering, max(estimated_recovery_time) AS delay_seconds
FROM clusterAllReplicas('posthog_migrations',system.clusters)
WHERE (cluster='posthog' AND replica_num IN (2,3))
   OR (cluster='posthog_writable' AND replica_num=1)
GROUP BY shard,replica
"""
PREFERRED_ROUTES = """
SELECT * FROM (
    SELECT 'read' AS pool, getMacro('shard') AS shard, getMacro('replica') AS replica, shard_num, replica_num
    FROM cluster('posthog',system.clusters) WHERE cluster='posthog_migrations' AND is_local
    UNION ALL
    SELECT 'write' AS pool, getMacro('shard') AS shard, getMacro('replica') AS replica, shard_num, replica_num
    FROM cluster('posthog_writable',system.clusters) WHERE cluster='posthog_migrations' AND is_local
)
"""
DISKS = """
SELECT getMacro('shard') AS shard, getMacro('replica') AS replica, free_space, total_space
FROM clusterAllReplicas('posthog_migrations',system.disks) WHERE name = 'default'
"""

Metrics = dict[str, int]


def arp_capacity(proc: Path = Path("/proc")) -> Metrics | None:
    """Read kernel-wide IPv4 neighbor occupancy and per-CPU insertion failures on this host."""
    try:
        limit = int((proc / "sys/net/ipv4/neigh/default/gc_thresh3").read_text())
        header, *lines = (proc / "net/stat/arp_cache").read_text().splitlines()
        columns = header.split()
        rows = [dict(zip(columns, line.split(), strict=True)) for line in lines if line.strip()]
        if limit <= 0 or not rows:
            return None
        # The kernel repeats the global entry count on each CPU line. Only the failure counters are per CPU.
        entries = max(int(row["entries"], 16) for row in rows)
        overflows = sum(int(row["table_fulls"], 16) for row in rows)
    except (OSError, ValueError, KeyError):
        return None
    return {
        "ok": int(entries < limit),
        "entries": entries,
        "limit": limit,
        "overflows_total": overflows,
    }


def group_summary(output: str) -> dict[str, tuple[str, int, int]]:
    result = {}
    for block in re.split(r"(?m)^GROUP\s+", output)[1:]:
        name = block.splitlines()[0].strip()
        fields = dict(re.findall(r"(?m)^(STATE|MEMBERS|TOTAL-LAG)[ \t]+(\S+)", block))
        if fields.get("STATE") and fields.get("MEMBERS", "").isdigit() and fields.get("TOTAL-LAG", "").isdigit():
            result[name] = fields["STATE"], int(fields["MEMBERS"]), int(fields["TOTAL-LAG"])
    return result


def cache_node_ready(info: str, *, replica_of: str | None, standalone: bool = False) -> bool:
    fields = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)
    expected = {
        "loading": "0",
        "aof_enabled": "1",
        "aof_last_write_status": "ok",
        "aof_last_bgrewrite_status": "ok",
        "rdb_last_bgsave_status": "ok",
    }
    if standalone:
        expected.update(role="master", connected_slaves="0")
    elif replica_of is None:
        expected.update(role="master", connected_slaves="2", min_slaves_good_slaves="2")
    else:
        expected.update(role="slave", master_host=replica_of, master_link_status="up", master_sync_in_progress="0")
    return expected.items() <= fields.items()


def check_cache(output: str, addresses: tuple[str, ...], port: str) -> Metrics:
    blocks = output.split("--end--")
    if len(blocks) != len(addresses) + 1 or blocks[-1].strip():
        raise ValueError("Incomplete cache response")
    primaries = set()
    ready = 0
    quorum = 0
    for address, block in zip(addresses, blocks[:-1], strict=True):
        status, info = block.split("--info--")
        answer, *pairs = status.strip().splitlines()
        master = dict(zip(pairs[::2], pairs[1::2], strict=True))
        primary = master["ip"]
        primaries.add(primary)
        if (
            answer.startswith("OK ")
            and primary in addresses
            and master["port"] == port
            and master["flags"] == "master"
            and master["num-other-sentinels"] == "2"
            and master["num-slaves"] == "2"
            and master["quorum"] == "2"
        ):
            quorum += 1
        ready += int(cache_node_ready(info, replica_of=None if address == primary else primary))
    return {
        "ok": int(quorum == ready == 3 and len(primaries) == 1),
        "healthy_sentinels": quorum,
        "ready_nodes": ready,
        "distinct_primaries": len(primaries),
    }


def replica_routing(rows: list[dict], members: set[tuple[str, str]], *, copies: int = 3) -> Metrics:
    expected = Counter((pool, shard) for pool in ("read", "write") for shard in {s for s, _ in members})
    actual = Counter((row["pool"], row["shard"]) for row in rows)
    faults = sum((expected - actual).values()) + sum((actual - expected).values())
    fallbacks = {"read": 0, "write": 0}
    for row in rows:
        pool = row["pool"]
        rank = int(row["replica_num"])
        if (
            (row["shard"], row["replica"]) not in members
            or row["shard"] != f"{int(row['shard_num']):02}"
            or not 1 <= rank <= copies
        ):
            faults += 1
        elif copies > 1 and pool in fallbacks and (rank == 1) != (pool == "write"):
            fallbacks[pool] += 1
    return {
        "routing_faults": faults,
        "read_fallback_shards": fallbacks["read"],
        "write_fallback_shards": fallbacks["write"],
    }


def signal_layout(replicas: list[dict], routes: list[dict], shards: int, *, per_shard: int = 3) -> Metrics:
    # Accept either installation layout, but require the same one on every host.
    sharded = any("/noshard/" not in path for row in replicas for _, path, _ in row["signal_storage"])
    reader = "posthog" if sharded else "posthog_single_shard"
    writer = "posthog_writable" if sharded else "posthog_single_shard"
    key = ",sipHash64(team_id,if(empty(trace_id),uuid,trace_id))" if sharded else ""
    expected_routes = {
        "kafka_logs_avro": "Kafka",
        "kafka_trace_spans_avro": "Kafka",
        "kafka_logs34_avro_mv": "posthog.writable_logs34",
        "kafka_trace_spans_avro_mv": "posthog.writable_trace_spans" if sharded else "posthog.trace_spans",
        "logs_distributed": f"Distributed('{reader}','posthog','logs34')",
        "trace_spans_distributed": f"Distributed('{reader}','posthog','trace_spans')",
        "writable_logs34": f"Distributed('{writer}','posthog','logs34'{key})",
    }
    if sharded:
        expected_routes["writable_trace_spans"] = f"Distributed('{writer}','posthog','trace_spans'{key})"
    faults = sum(dict(row["signal_routes"]) != expected_routes for row in routes)
    copies = per_shard if sharded else per_shard * shards
    for row in replicas:
        group = row["shard"] if sharded else "noshard"
        expected = {(name, f"/clickhouse/tables/{group}/posthog.{name}", copies) for name in ("logs34", "trace_spans")}
        actual = {(name, path, int(count)) for name, path, count in row["signal_storage"]}
        faults += actual != expected
    return {
        "signal_layout_faults": faults,
        "signal_shards": shards if sharded else 1,
        "signal_copies": copies,
    }


class ClusterChecks:
    coordination: tuple[str, ...] = ()
    clickhouse_copies = 3
    storage_copies = 2
    dedicated_kafka = False
    expected_event_partitions: int | None = None
    expected_clickhouse: set[tuple[str, str]] | None = None
    consumer_hosts = 3
    app_groups = GROUPS
    clickhouse_groups = CLICKHOUSE_GROUPS

    def __init__(self, compose: list[str], services: dict, suffix: str = "", *, configs: dict | None = None):
        self.compose = compose
        self.suffix = suffix
        kraft = any(name + suffix in services for name in KRAFT_SERVICES)
        required = (REQUIRED - {"redpanda"}) | set(KRAFT_SERVICES) if kraft else REQUIRED
        if not {name + suffix for name in required} <= services.keys() or (kraft and "redpanda" + suffix in services):
            raise ValueError("Use the Compose file for one of the three main data nodes.")
        self.client = "kafka-client" if kraft else "redpanda"
        self.controller = services["kafka-controller" + suffix]["environment"] if kraft else None
        self.reader_hosts = expected_reader_hosts(services["clickhouse" + suffix], configs or {})
        self.cohort_hosts = expected_reader_hosts(services["clickhouse" + suffix], configs or {}, Reader.COHORTS)
        self.storage_ttls = dict(STORAGE_RULES)
        storage = services["seaweedfs" + suffix].get("environment", {})
        self.cohorts_enabled = bool(storage.get("COHORT_CHECKPOINT_ACCESS_KEY_ID"))
        if self.cohort_hosts and not self.cohorts_enabled:
            raise ValueError("A cohort reader requires durable checkpoint storage.")
        if self.cohorts_enabled:
            self.storage_ttls["/buckets/posthog-cohorts/"] = "4d"
        if storage.get("EMAIL_ATTACHMENT_ACCESS_KEY_ID"):
            self.storage_ttls["/buckets/posthog-files/email-attachments/"] = "37d"
        self.brokers = services["clickhouse" + suffix]["environment"]["KAFKA_HOSTS"]
        self.hosts = tuple(address.removesuffix(":9092") for address in self.brokers.split(","))
        if (
            len(self.hosts) != 3
            or len(set(self.hosts)) != 3
            or not all(map(_valid_node_address, self.hosts))
            or self.brokers != ",".join(f"{host}:9092" for host in self.hosts)
        ):
            raise ValueError("Expected three distinct private brokers on port 9092.")
        self.ports = {cache: services[cache + suffix]["environment"]["REDIS_PORT"] for cache in CACHES}
        if any(services[cache + suffix]["environment"]["REDIS_NODE_ADDRESS"] not in self.hosts for cache in CACHES):
            raise ValueError("Cache host is outside the broker cluster.")

    def execute(self, service: str, *command: str) -> str:
        return subprocess.run(
            [*self.compose, "exec", "-T", service + self.suffix, *command],
            text=True,
            capture_output=True,
            timeout=20,
            check=True,
        ).stdout

    def patroni(self) -> Metrics:
        members = json.loads(self.execute("postgresql", "patronictl", "-c", "/etc/patroni.yml", "list", "-f", "json"))
        streaming = [m for m in members if m["State"] == "streaming" and m["Role"] in {"Replica", "Sync Standby"}]
        leaders = sum(m["Role"] == "Leader" and m["State"] == "running" for m in members)
        synchronous = sum(m["Role"] == "Sync Standby" for m in streaming)
        lag = max((int(m["Replay Lag"]) for m in streaming), default=0)
        timelines = {int(m["TL"]) for m in members}
        ok = (
            len(members) == 3
            and {m["Host"] for m in members} == {f"{h}:5433" for h in self.hosts}
            and len(timelines) == leaders == synchronous == 1
            and len(streaming) == 2
            and 0 <= lag <= 1048576
        )
        return {
            "ok": int(ok),
            "leaders": leaders,
            "streaming": len(streaming),
            "synchronous": synchronous,
            "max_replay_lag_bytes": lag,
        }

    def etcd(self) -> Metrics:
        rows = json.loads(
            self.execute(
                "etcd", "etcdctl", "--endpoints=http://127.0.0.1:2379", "endpoint", "status", "--cluster", "-w", "json"
            )
        )
        members = [r["Status"] for r in rows]
        ids = {m["header"]["member_id"] for m in members}
        leaders = {m["leader"] for m in members}
        busy = max(int(m["dbSize"]) * 100 // int(m["dbSizeQuota"]) for m in members)
        lag = max(int(m["raftIndex"]) - int(m["raftAppliedIndex"]) for m in members)
        ok = (
            len(rows) == len(ids) == 3
            and {r["Endpoint"] for r in rows} == {f"http://{h}:2379" for h in (self.coordination or self.hosts)}
            and len(leaders) == 1
            and leaders <= ids
            and 0 not in leaders
            and len({(m["header"]["cluster_id"], m["raftTerm"]) for m in members}) == 1
            and not any(m.get("errors") or m.get("isLearner") for m in members)
            and busy < 90
            and lag >= 0
        )
        return {"ok": int(ok), "members": len(ids), "max_quota_percent": busy, "max_unapplied_entries": lag}

    def cache(self, name: str) -> Metrics:
        return check_cache(
            self.execute(name, "sh", "-ec", CACHE_STATUS, "check", *self.hosts), self.hosts, self.ports[name]
        )

    def redpanda_health(self) -> tuple[dict[str, int], Metrics]:
        status = json.loads(
            self.execute("redpanda", "rpk", "cluster", "health", "-X", "admin.hosts=127.0.0.1:9644", "--format", "json")
        )
        topics = json.loads(
            self.execute("redpanda", "rpk", "-X", "brokers=" + self.brokers, "topic", "list", "--format", "json")
        )
        partitions = {t["name"]: int(t["partitions"]) for t in topics}
        nontriplicated = sum(t["replicas"] != 3 for t in topics)
        brokers = len(set(status["all_nodes"]))
        leaderless = int(status["leaderless_count"])
        under = int(status["under_replicated_count"])
        ok = (
            status["is_healthy"] is True
            and brokers == 3
            and not status["nodes_down"]
            and not status.get("nodes_in_recovery_mode")
            and under == leaderless == nontriplicated == 0
        )
        return partitions, {
            "ok": int(ok),
            "brokers": brokers,
            "leaderless": leaderless,
            "under_replicated": under,
            "topics": len(topics),
            "non_triplicated_topics": nontriplicated,
        }

    def kafka(self) -> Metrics:
        if self.controller is not None:
            partitions, metrics = kraft_health(
                self.execute, self.brokers, self.controller, dedicated=self.dedicated_kafka
            )
        else:
            partitions, metrics = self.redpanda_health()
        event_partitions = partitions.get("clickhouse_events_json", 0)
        signal_partitions = [partitions.get(topic, 0) for topic in SIGNAL_TOPICS]
        layout_ok = (
            event_partitions == self.expected_event_partitions
            if self.expected_event_partitions
            else event_partitions >= 3
        )
        ready = partitions.get("personhog_updates") == 1 and layout_ok and min(signal_partitions) > 0
        return {
            **metrics,
            "ok": int(metrics["ok"] == 1 and ready),
            "min_signal_partitions": min(signal_partitions),
            "signal_partition_warnings": sum(count < event_partitions for count in signal_partitions),
        }

    def personhog(self) -> Metrics:
        session = read_session(self.execute)
        return {"ok": 1, "owner": session.owner}

    def consumers(self) -> Metrics:
        groups = (*self.clickhouse_groups, *self.app_groups)
        if self.cohorts_enabled:
            groups += ("cohort-event-shuffler",)
        if self.cohort_hosts:
            groups += ("cdp-cohort-membership-sweeper",)
        data = group_summary(
            self.execute(
                self.client, "rpk", "-X", "brokers=" + self.brokers, "group", "describe", "--print-summary", *groups
            )
        )
        metrics = {}
        for name in groups:
            state, members, lag = data.get(name, ("", 0, -1))
            label = name.replace("-", "_")
            metrics[label + "_members"] = members
            metrics[label + "_lag"] = lag
            metrics[label + "_ready"] = int(
                state == "Stable" and members >= (self.consumer_hosts if name in self.clickhouse_groups else 2)
            )
        metrics["ok"] = int(all(v for k, v in metrics.items() if k.endswith("_ready")))
        return metrics

    def zookeeper(self) -> Metrics:
        responding = sum(
            self.execute("zookeeper", "sh", "-ec", 'echo ruok | nc -w 3 "$1" 2181', "check", host).strip() == "imok"
            for host in (self.coordination or self.hosts)
        )
        return {"ok": int(responding == 3), "responding": responding}

    def temporal(self) -> Metrics:
        clusters = set()
        serving = 0
        for host in self.hosts:

            def request(action: str, host: str = host) -> dict:
                return json.loads(
                    self.execute(
                        "temporal",
                        "temporal",
                        "operator",
                        "cluster",
                        action,
                        "--address",
                        host + ":7233",
                        "--output",
                        "json",
                    )
                )

            serving += int(request("health")["status"] == "SERVING")
            clusters.add(request("describe")["clusterId"])
        return {
            "ok": int(len(clusters) == 1 and all(clusters) and serving == len(self.hosts)),
            "serving": serving,
            "distinct_clusters": len(clusters),
        }

    def query(self, sql: str) -> list[dict]:
        data = self.execute(
            "clickhouse",
            "clickhouse-client",
            "--format",
            "JSONEachRow",
            "--query",
            sql + " SETTINGS skip_unavailable_shards=0, max_execution_time=12",
        )
        return [json.loads(row) for row in data.splitlines() if row.strip()]

    def clickhouse(self) -> Metrics:
        topology = self.query("SELECT shard_num, host_name FROM system.clusters WHERE cluster='posthog_migrations'")
        expected = Counter(f"{int(row['shard_num']):02}" for row in topology)
        replicas = self.query(REPLICAS.format(copies=self.clickhouse_copies))
        routes = self.query(EVENT_ROUTES)
        disks = self.query(DISKS)
        recovery = self.query(ROUTE_RECOVERY)
        members = {(r["shard"], r["replica"]) for r in replicas}
        complete = (
            len({row["host_name"] for row in topology}) == len(topology) == len({r["replica"] for r in replicas})
            and Counter(row["shard"] for row in replicas) == expected
            and set(expected.values()) == {self.clickhouse_copies}
            and (self.expected_clickhouse is None or self.expected_clickhouse == members)
            and all(
                len(rows) == len(members) and {(r["shard"], r["replica"]) for r in rows} == members
                for rows in (routes, disks, recovery)
            )
            and all(int(row["routes"]) == len(members) for row in recovery)
            and len({int(r["tables"]) for r in replicas}) == 1
        )
        failures = sum(int(row["failed"]) + int(row["unavailable"]) + int(row["errors"]) for row in replicas)
        events = sum(int(r["event_tables"]) != 3 for r in replicas) + sum(
            int(r["routes"]) != 6 or int(r["extra"]) != 0 for r in routes
        )
        monitoring = sum(int(r["monitoring_routes"]) != 8 or int(r["redundant_routes"]) != 0 for r in routes)
        archive = sum(int(r["archive_routes"]) != 5 for r in routes)
        signals = signal_layout(replicas, routes, len(expected), per_shard=self.clickhouse_copies)
        lag = max(int(r["lag"]) for r in replicas)
        busy = max(100 - int(r["free_space"]) * 100 // int(r["total_space"]) for r in disks)
        queues = self.query("""SELECT countIf(is_blocked OR (error_count>0 AND data_files>0)) AS failed,
        sum(data_files) AS files, sum(data_compressed_bytes) AS pending_bytes,
        sum(broken_data_files) AS broken_files, sum(broken_data_compressed_bytes) AS broken_bytes,
        (SELECT sum(value) FROM clusterAllReplicas('posthog_migrations',system.events)
            WHERE name = 'SystemLogErrorOnFlush') AS log_flush_errors
        FROM clusterAllReplicas('posthog_migrations',system.distribution_queue) WHERE database='posthog'""")
        routing = replica_routing(self.query(PREFERRED_ROUTES), members, copies=self.clickhouse_copies)
        errors = int(queues[0]["failed"])
        broken = int(queues[0]["broken_files"])
        invalid_readers = check_readers(self.query, members, self.reader_hosts)
        invalid_cohort_readers = check_readers(self.query, members, self.cohort_hosts, Reader.COHORTS)
        return {
            "ok": int(
                complete
                and monitoring == archive == routing["routing_faults"] == 0
                and failures
                == events
                == errors
                == broken
                == invalid_readers
                == invalid_cohort_readers
                == signals["signal_layout_faults"]
                == 0
                and lag <= 60
                and busy < 90
            ),
            **signals,
            **routing,
            "recovering_preferred_routes": sum(int(r["recovering"]) for r in recovery),
            "max_route_recovery_seconds": max((int(r["delay_seconds"]) for r in recovery), default=0),
            "archive_layout_faults": archive,
            "system_log_flush_errors": int(queues[0]["log_flush_errors"]),
            "shards": len(expected),
            "replicas": len(members),
            "complete": int(complete),
            "replication_faults": failures,
            "reader_enabled": int(bool(self.reader_hosts)),
            "reader_faults": invalid_readers,
            "cohort_reader_enabled": int(bool(self.cohort_hosts)),
            "cohort_reader_faults": invalid_cohort_readers,
            "max_lost_part_count": max(int(r["max_lost"]) for r in replicas),
            "parts_to_check": sum(int(r["pending_checks"]) for r in replicas),
            "recorded_queue_errors": sum(int(r["recorded_errors"]) for r in replicas),
            "event_layout_faults": events,
            "monitoring_layout_faults": monitoring,
            "max_lag_seconds": lag,
            "max_queue": max(int(r["queue"]) for r in replicas),
            "distribution_errors": errors,
            "distribution_files": int(queues[0]["files"]),
            "distribution_bytes": int(queues[0]["pending_bytes"]),
            "broken_distribution_files": broken,
            "broken_distribution_bytes": int(queues[0]["broken_bytes"]),
            "min_free_bytes": min(int(r["free_space"]) for r in disks),
            "max_used_percent": busy,
            "disk_warning": int(busy >= 80),
        }

    def storage_rules(self, host: str) -> tuple[int, int]:
        raw = self.execute(
            "seaweedfs",
            "sh",
            "-ec",
            'printf "fs.configure\\n" | weed shell -master="$1:9333" -filer="$1:8888"',
            "read-rules",
            host,
        )
        rules = json.loads(raw)["locations"]
        missing = set(self.storage_ttls)
        seen: set[str] = set()
        errors = growth = 0
        for rule in rules:
            prefix = rule["locationPrefix"]
            if prefix not in self.storage_ttls and not prefix.startswith("/buckets/"):
                continue
            errors += int(
                prefix in seen
                or rule.get("replication") != ("000" if self.storage_copies == 1 else "001")
                or (prefix in self.storage_ttls and rule.get("ttl", "") != self.storage_ttls[prefix])
            )
            growth += int(rule.get("volumeGrowthCount") != 0)
            missing.discard(prefix)
            seen.add(prefix)
        return errors + len(missing), growth

    def seaweedfs(self) -> Metrics:
        peers = {host + ":9333.19333": host for host in self.hosts}
        leaders = set()
        elected = set()
        healthy = 0
        replicas: dict[int, dict[str, tuple[int, int, int]]] = {}
        incorrect = 0
        rule_errors = fixed_growth = configured = 0
        for host in self.hosts:
            errors, growth = self.storage_rules(host)
            rule_errors += errors
            fixed_growth += growth
            configured += int(not (errors or growth))
            status = self.http(host, "9333/cluster/status")
            leaders.add(status["Leader"])
            if status.get("IsLeader"):
                elected.add(host + ":9333.19333")
            valid_peers = set(status.get("Peers") or []) == set(peers) - {host + ":9333.19333"}
            healthy += int(
                valid_peers
                and all(
                    self.execute(
                        self.client,
                        "curl",
                        "--noproxy",
                        "*",
                        "-fsS",
                        "-m",
                        "4",
                        "-o",
                        "/dev/null",
                        "-w",
                        "%{http_code}",
                        f"http://{host}:{port}/healthz",
                    )
                    == "200"
                    for port in (8888, 8333)
                )
            )
            for volume in self.http(host, "8084/status")["Volumes"]:
                copies = replicas.setdefault(int(volume["Id"]), {})
                copies[host] = (int(volume["FileCount"]), int(volume["DeleteCount"]), int(volume["Size"]))
                placement = volume["ReplicaPlacement"]
                incorrect += int(
                    placement.get("node", 0) != self.storage_copies - 1
                    or placement.get("rack", 0) != 0
                    or placement.get("dataCenter", 0) != 0
                )
        topology = self.http(self.hosts[0], "9333/dir/status")["Topology"]
        slots = {
            node["Url"]: int(node["Max"]) - int(node["Volumes"])
            for dc in topology["DataCenters"]
            for rack in dc["Racks"]
            for node in rack["DataNodes"]
        }
        bad_copies = sum(len(copies) != self.storage_copies for copies in replicas.values())
        mismatches = sum(len(set(copies.values())) > 1 for copies in replicas.values())
        empty = sum(
            len(copies) == self.storage_copies
            and all(files == 0 and deletes == 0 and 0 <= size <= 8 for files, deletes, size in copies.values())
            for copies in replicas.values()
        )
        ready_slots = sum(value >= 2 for value in slots.values())
        ok = (
            healthy == len(self.hosts)
            and configured == len(self.hosts)
            and len(elected) == 1
            and elected == leaders
            and leaders <= set(peers)
            and replicas
            and not (incorrect or bad_copies)
            and set(slots) == {h + ":8084" for h in self.hosts}
            and ready_slots >= self.storage_copies
        )
        return {
            "ok": int(bool(ok)),
            "healthy_nodes": healthy,
            "leaders": len(elected),
            "volumes": len(replicas),
            "empty_volumes": empty,
            "replica_stat_mismatches": mismatches,
            "incorrect_copy_count": bad_copies,
            "incorrect_placement": incorrect,
            "free_slots": sum(slots.values()),
            "growth_nodes": ready_slots,
            "expected_growth_nodes": len(self.hosts),
            "configured_filers": configured,
            "invalid_rules": rule_errors,
            "fixed_growth_rules": fixed_growth,
        }

    def http(self, host: str, endpoint: str) -> dict:
        return json.loads(
            self.execute(self.client, "curl", "--noproxy", "*", "-fsS", "-m", "4", f"http://{host}:{endpoint}")
        )

    def collect(self) -> dict[str, Metrics]:
        probes: dict[str, Callable[[], Metrics]] = {
            "postgresql": self.patroni,
            "etcd": self.etcd,
            "kafka": self.kafka,
            "consumers": self.consumers,
            "personhog": self.personhog,
            "zookeeper": self.zookeeper,
            "clickhouse": self.clickhouse,
            "seaweedfs": self.seaweedfs,
            "temporal": self.temporal,
            **{name.replace("-", "_"): (lambda cache=name: self.cache(cache)) for name in CACHES},
        }

        if self.cohorts_enabled:
            probes["realtime_cohorts"] = lambda: check_cohorts(
                self.execute, self.brokers, backfill=bool(self.cohort_hosts), client=self.client
            )

        if self.cohort_hosts:
            probes["cohort_backfills"] = lambda: check_backfills(self.execute)

        return self.run_probes(probes)

    @staticmethod
    def run_probes(probes: dict[str, Callable[[], Metrics]]) -> dict[str, Metrics]:
        def check(name: str) -> Metrics:
            try:
                return {**probes[name](), "probe_error": 0}
            except (
                subprocess.SubprocessError,
                OSError,
                ValueError,
                TypeError,
                KeyError,
                IndexError,
                AttributeError,
                ArithmeticError,
            ):
                return {"ok": 0, "probe_error": 1}

        with ThreadPoolExecutor(max_workers=3) as pool:
            return dict(zip(probes, pool.map(check, probes), strict=True))


def report(checks: dict[str, Metrics], prometheus: bool) -> int:
    ok = bool(checks) and all(c["ok"] == 1 for c in checks.values())
    if prometheus:
        sys.stdout.write(f"posthog_cluster_ok {int(ok)}\n")
        for name, metrics in sorted(checks.items()):
            for key, value in sorted(metrics.items()):
                sys.stdout.write(f"posthog_cluster_{name}_{key} {value}\n")
    else:
        sys.stdout.write(json.dumps({"ok": ok, "checks": checks}, sort_keys=True) + "\n")
    return 0 if ok else 1

"""Physical storage for logs and spans in the self-managed ClickHouse cluster."""

from django.conf import settings

from posthog.clickhouse.table_engines import Distributed, MergeTreeEngine, ReplicationScheme

SHARD_KEY = "sipHash64(team_id, if(empty(trace_id), uuid, trace_id))"


def sharded_signals_enabled() -> bool:
    return (
        settings.SELF_MANAGED_SHARD_LOGS_AND_TRACES
        and settings.SELF_MANAGED_CLICKHOUSE_CLUSTER
        and not settings.EE_AVAILABLE
        and not settings.CLOUD_DEPLOYMENT
    )


def storage_engine(table: str) -> MergeTreeEngine:
    scheme = ReplicationScheme.SHARDED if sharded_signals_enabled() else ReplicationScheme.REPLICATED
    return MergeTreeEngine(table, replication_scheme=scheme)


def read_engine(table: str) -> Distributed:
    cluster = settings.CLICKHOUSE_CLUSTER if sharded_signals_enabled() else settings.CLICKHOUSE_LOGS_CLUSTER
    return Distributed(data_table=table, cluster=cluster)


def write_engine(table: str) -> Distributed:
    if sharded_signals_enabled():
        return Distributed(data_table=table, cluster=settings.CLICKHOUSE_WRITABLE_CLUSTER, sharding_key=SHARD_KEY)
    return Distributed(data_table=table, cluster=settings.CLICKHOUSE_LOGS_WRITE_CLUSTER)


def writable_trace_spans_sql() -> str:
    database = settings.CLICKHOUSE_LOGS_CLUSTER_DATABASE
    return f"""
CREATE TABLE IF NOT EXISTS {database}.writable_trace_spans AS {database}.trace_spans
ENGINE = {write_engine("trace_spans")}
SETTINGS background_insert_batch = 1
"""


SIGNAL_TABLES = ("logs34", "trace_spans")
READ_TABLES = {"logs_distributed": "logs34", "trace_spans_distributed": "trace_spans"}
WRITE_TABLES = {"writable_logs34": "logs34", "writable_trace_spans": "trace_spans"}
VIEW_TARGETS = {"kafka_logs34_avro_mv": "writable_logs34", "kafka_trace_spans_avro_mv": "writable_trace_spans"}
SIGNAL_OBJECTS = (*SIGNAL_TABLES, *READ_TABLES, *WRITE_TABLES, *VIEW_TARGETS)
SIGNAL_LAYOUT_SQL = """
SELECT t.name, t.engine,
    if(t.engine = 'Distributed', t.engine_full, '') AS destination,
    if(t.engine = 'MaterializedView', extract(t.create_table_query, ' TO ([A-Za-z0-9_.]+)'), '') AS target,
    ifNull(r.zookeeper_path, '') AS path, getMacro('shard') AS shard
FROM system.tables AS t
LEFT JOIN system.replicas AS r ON r.database=t.database AND r.table=t.name
WHERE t.database = %(database)s AND t.name IN %(names)s
"""


def verify_signal_objects(rows: list[tuple[str, str, str, str, str, str]], *, complete: bool) -> None:
    sharded = sharded_signals_enabled()
    required = set(SIGNAL_OBJECTS)
    if not sharded:
        required.remove("writable_trace_spans")
    for name, engine, destination, target, path, shard in rows:
        if name not in required:
            raise ValueError(f"Unexpected ClickHouse log or trace object {name}. Check shard_logs_and_traces.")
        required.remove(name)
        if name in SIGNAL_TABLES:
            group = shard if sharded else "noshard"
            if engine != "ReplicatedMergeTree" or path != f"/clickhouse/tables/{group}/posthog.{name}":
                raise ValueError(
                    f"Existing {name} layout conflicts with shard_logs_and_traces. Restore the original setting."
                )
        elif name in READ_TABLES or name in WRITE_TABLES:
            if not complete and name in READ_TABLES:
                # Before migration 0280, logs_distributed still points to logs32.
                continue
            expected = read_engine(READ_TABLES[name]) if name in READ_TABLES else write_engine(WRITE_TABLES[name])
            actual = destination.partition(" SETTINGS ")[0]
            if engine != "Distributed" or "".join(actual.split()) != "".join(str(expected).split()):
                raise ValueError(f"Unexpected distributed route for {name}. Check the ClickHouse deployment settings.")
        elif complete:
            expected_target = VIEW_TARGETS[name]
            if not sharded and name == "kafka_trace_spans_avro_mv":
                expected_target = "trace_spans"
            if (
                engine != "MaterializedView"
                or target != f"{settings.CLICKHOUSE_LOGS_CLUSTER_DATABASE}.{expected_target}"
            ):
                raise ValueError(f"Incorrect Kafka materialized view destination for {name}.")
    if complete and required:
        raise ValueError(f"Missing log or trace objects: {sorted(required)}")

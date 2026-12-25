"""Check the compact lab's fresh event layout and observed ClickHouse routes."""

import logging
from collections import Counter

from tools.self_managed_deploy.cluster_probe import READ_TABLES, REPLICA_TABLES
from tools.self_managed_deploy.compact_runtime import CompactData
from tools.self_managed_deploy.event_probe import CaptureWindow, query_by_id

logger = logging.getLogger(__name__)

ROUTES = {
    "events": "posthog",
    "events_recent": "posthog_primary_replica",
    "events_json_recent": "posthog_primary_replica",
    **{"writable_" + table: "posthog_writable" for table in READ_TABLES},
}
EXCLUDED = (
    "sharded_events_json",
    "writable_events_json",
    "events_json",
    "kafka_events_json_native_json",
    "events_json_table_mv",
)
WRITE_LOG = r"""
SELECT name, splitByChar('\n', value)[3] AS origin
FROM system.zookeeper
WHERE path = '/clickhouse/tables/01/posthog.events/log'
  AND splitByChar('\n', value)[5] = 'get'
SETTINGS max_execution_time = 15
"""


def check_tables(rows: list[dict], replicas: set[str]) -> None:
    expected = Counter((host, name) for host in replicas for name in (*REPLICA_TABLES, *ROUTES))
    if not replicas or Counter((row["replica"], row["name"]) for row in rows) != expected:
        raise RuntimeError("Check for missing event tables or redundant JSON objects in the fresh lab.")
    for row in rows:
        table, engine = row["name"], row["engine"]
        if table in ROUTES:
            if not engine.startswith(f"Distributed('{ROUTES[table]}',"):
                raise RuntimeError(f"Unexpected distributed cluster for {table}.")
        elif not engine.startswith("Replicated") or (table.endswith("_recent") and "toIntervalDay(9)" not in engine):
            raise RuntimeError(f"Check replication and retention on {table}.")


def check_layout(lab: CompactData) -> None:
    names = (*REPLICA_TABLES, *ROUTES, *EXCLUDED)
    rows = lab.query(f"""
        SELECT getMacro('replica') AS replica, name, engine_full AS engine
        FROM clusterAllReplicas('posthog_migrations', system.tables)
        WHERE database = 'posthog' AND name IN {names}
        SETTINGS skip_unavailable_shards = 0
        """)
    check_tables(rows, lab.replicas)
    logger.info(
        "Verified replicas, distributed tables, both nine-day TTLs and absence of all five redundant JSON objects."
    )


def check_routes(
    lab: CompactData, before: list[dict], window: CaptureWindow, *, unavailable: str | None = None
) -> None:
    active = lab.replicas - {unavailable}
    writer, reader = min(active), max(active)
    existing = {row["name"] for row in before}
    sources = {row["origin"] for row in lab.query(WRITE_LOG) if row["name"] not in existing}
    if sources != {f"source replica: {writer}"}:
        raise RuntimeError(f"Expected fresh event inserts on {writer}. Check ClickHouse replication logs.")
    for table in READ_TABLES:
        target = reader if table == "events" else writer
        for host in sorted(active):
            original = lab.probe_node
            try:
                lab.probe_node = int(host.removeprefix("ch-"))
                rows = query_by_id(
                    lab,
                    window.team,
                    window.marker,
                    f"""
                    SELECT getMacro('replica') AS replica, toString(uuid) AS id, distinct_id AS person
                    FROM posthog.{table}
                    WHERE team_id={{team:Int64}} AND event=concat('pilot_handoff_',toString({{marker:UUID}}))
                      AND timestamp >= now() - INTERVAL 1 HOUR
                    SETTINGS skip_unavailable_shards=0
                """,
                )
            finally:
                lab.probe_node = original
            results = Counter((r["replica"], r["id"], r["person"]) for r in rows)
            if results != Counter((target, uid, person) for uid, person in window.expected.items()):
                raise RuntimeError(f"Unexpected {table} results or replica via {host}. Expected reads on {target}.")
    logger.info("Verified event inserts on %s, main reads on %s and recent reads on %s.", writer, reader, writer)

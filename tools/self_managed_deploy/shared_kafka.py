"""Retire redundant monitoring consumers on one self-managed ClickHouse node."""

import os
import sys
import json
import argparse
import subprocess
from collections.abc import Callable
from pathlib import Path

from tools.self_managed_deploy.data_services import _valid_node_address

# Only the pairs created by 0227 have identical inputs and destinations on a shared cluster.
ROUTES = (
    ("app_metrics2", "app_metrics2", "clickhouse_app_metrics2", "group1", "clickhouse_app_metrics2_ws"),
    ("log_entries_v3", "log_entries", "log_entries", "clickhouse_log_entries", "clickhouse_log_entries_ws"),
    ("tophog", "tophog", "clickhouse_tophog", "clickhouse_tophog", "clickhouse_tophog_ws"),
)
PRIMARY = tuple(name for base, *_ in ROUTES for name in ("kafka_" + base, base + "_mv"))
EXTRA = tuple(name for _, name_base, *_ in ROUTES for name in (name_base + "_ws_mv", "kafka_" + name_base + "_ws"))
NAMES = ",".join(f"'{name}'" for name in (*PRIMARY, *EXTRA))
OBJECTS = f"""
SELECT name, uuid, engine, engine_full, create_table_query, as_select, dependencies_database, dependencies_table,
  schema_rows
FROM system.tables
INNER JOIN (
    SELECT table, arraySort(groupArray((position, name, type))) AS schema_rows
    FROM system.columns WHERE database='posthog' AND table IN ({NAMES}) GROUP BY table
) AS columns_by_table ON name=columns_by_table.table
WHERE database='posthog' AND name IN ({NAMES}) FORMAT JSONEachRow
"""
DETACHED = f"""
SELECT table, uuid, is_permanently FROM system.detached_tables
WHERE database='posthog' AND table IN ({NAMES}) FORMAT JSONEachRow
"""
BROKERS = """
set -eu
file=/var/lib/clickhouse/preprocessed_configs/config.xml
for alias in msk_cluster warpstream_ingestion; do
    actual=$(clickhouse extract-from-config --config-file "$file" --key "named_collections.$alias.kafka_broker_list")
    test -n "$actual" && test "$actual" = "$KAFKA_HOSTS" || exit 1
done
printf '%s' "$KAFKA_HOSTS"
"""


def verify_routes(rows: dict[str, dict]) -> tuple[str, ...]:
    if set(rows) not in (set(PRIMARY), set(PRIMARY + EXTRA)):
        raise ValueError("Incomplete monitoring routes.")
    redundant = set(EXTRA) <= rows.keys()
    for base, suffix, topic, group, duplicate_group in ROUTES:
        signatures = []
        for source, collection, consumer in (
            (base, "msk_cluster", group),
            (suffix + "_ws", "warpstream_ingestion", duplicate_group),
        ):
            if source != base and not redundant:
                continue
            table, view = "kafka_" + source, source + "_mv"
            kafka, mv = rows[table], rows[view]
            engine = kafka["engine_full"]
            projection = mv["as_select"]
            expected = f"Kafka({collection}, kafka_topic_list = '{topic}', kafka_group_name = '{consumer}', kafka_format = 'JSONEachRow')"
            if (
                kafka["engine"] != "Kafka"
                or not engine.startswith(expected)
                or kafka["dependencies_database"] != ["posthog"]
                or kafka["dependencies_table"] != [view]
                or mv["engine"] != "MaterializedView"
                or mv["dependencies_table"]
                or f" TO posthog.writable_{suffix} " not in mv["create_table_query"]
                or f" FROM posthog.{table}" not in projection
            ):
                raise ValueError(f"Unexpected monitoring definition for {table}.")
            columns = kafka["schema_rows"]
            if not columns:
                raise ValueError(f"Missing columns for {table}.")
            signatures.append(
                (columns, engine[len(expected) :], projection.replace(f" FROM posthog.{table}", " FROM source"))
            )
        if signatures[0] != signatures[-1]:
            raise ValueError(f"The two routes for {topic} differ.")
    return EXTRA if redundant else ()


def read_rows(query: Callable[[str], str], sql: str, key: str) -> dict[str, dict]:
    rows = [json.loads(line) for line in query(sql).splitlines() if line.strip()]
    if len({row[key] for row in rows}) != len(rows):
        raise ValueError("Ambiguous metadata.")
    return {row[key]: row for row in rows}


ASSIGNED = f"""
SELECT table, groupUniqArrayArray(assignments.topic) AS topics
FROM clusterAllReplicas('posthog_migrations', system.kafka_consumers)
WHERE database='posthog' AND table IN ({NAMES})
GROUP BY table SETTINGS skip_unavailable_shards=0, max_execution_time=12 FORMAT JSONEachRow
"""


def plan(execute: Callable[..., str]) -> tuple[dict[str, dict], tuple[str, ...]]:
    brokers = execute("sh", "-ec", BROKERS).strip().split(",")
    if (
        len(brokers) != 3
        or len(set(brokers)) != 3
        or not all(broker.endswith(":9092") and _valid_node_address(broker.removesuffix(":9092")) for broker in brokers)
    ):
        raise ValueError("Expected three private Kafka brokers.")

    def query(sql: str) -> str:
        return execute("clickhouse-client", "--query", sql)

    rows = read_rows(query, OBJECTS, "name")
    extra = verify_routes(rows)
    assigned = read_rows(query, ASSIGNED, "table")
    for base, _, topic, *_ in ROUTES:
        if assigned.get("kafka_" + base, {}).get("topics") != [topic]:
            raise ValueError(f"No active primary consumer for {topic}.")
    detached = read_rows(query, DETACHED, "table")
    if detached and (extra or set(detached) != set(EXTRA) or any(not r["is_permanently"] for r in detached.values())):
        raise ValueError("Resolve partially detached objects before continuing.")
    return rows, extra


def retire(execute: Callable[..., str], backup: Path) -> int:
    rows, extra = plan(execute)
    if not extra:
        return 0
    with os.fdopen(os.open(backup, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        json.dump({n: {"uuid": rows[n]["uuid"], "ddl": rows[n]["create_table_query"]} for n in extra}, f)
        f.flush()
        os.fsync(f.fileno())

    def query(sql: str) -> str:
        return execute("clickhouse-client", "--query", sql)

    for name in extra:
        expected = rows[name]
        if expected["engine"] == "Kafka":
            expected = {**expected, "dependencies_table": [], "dependencies_database": []}
        if expected != read_rows(query, OBJECTS, "name").get(name):
            raise ValueError("Metadata changed during the operation.")
        query(f"DETACH TABLE posthog.{name} PERMANENTLY SYNC")
        detached = read_rows(query, DETACHED, "table")[name]
        if not detached["is_permanently"] or detached["uuid"] != rows[name]["uuid"]:
            raise ValueError("Detached metadata does not match the saved object.")
    after, pending = plan(execute)
    if pending or any(after[n]["uuid"] != rows[n]["uuid"] for n in PRIMARY):
        raise ValueError("Check the primary monitoring routes before continuing.")
    return len(extra)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose", required=True, type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--backup", type=Path)
    args = parser.parse_args()
    if args.apply != bool(args.backup):
        parser.error("Use --apply and --backup together.")

    def execute(*args_: str) -> str:
        return subprocess.run(
            ["docker", "compose", "-f", str(args.compose.resolve()), "exec", "-T", "clickhouse", *args_],
            capture_output=True,
            check=True,
            text=True,
            timeout=45,
        ).stdout

    try:
        if args.apply:
            sys.stdout.write(json.dumps({"detached": retire(execute, args.backup)}) + "\n")
        else:
            _, names = plan(execute)
            sys.stdout.write(json.dumps({"would_detach": names}) + "\n")
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        sys.stderr.write(
            "Stopped. Check the broker settings, primary assignments and local active and detached tables before retrying.\n"
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

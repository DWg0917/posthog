"""Inspect or switch the query archive writer on one self-managed ClickHouse host."""

import sys
import json
import argparse
import subprocess
from collections.abc import Callable
from pathlib import Path
from uuid import UUID

WRITER = "writable_query_log_archive_v3"
STANDBY = "self_managed_query_log_archive_v3_standby"
BUFFER = "query_log_archive_v3_buffer"
DATA = "sharded_query_log_archive_v3"
VIEW = "ops_query_log_archive_v3_mv"
READER = "query_log_archive"
LEGACY_ENGINE = f"Distributed('ops','posthog','{BUFFER}')"
ROUTED_ENGINE = f"Distributed('posthog_writable','posthog','{BUFFER}',sipHash64(initial_query_id))"
CREATE = f"CREATE TABLE posthog.{STANDBY} AS posthog.{WRITER} ENGINE = {ROUTED_ENGINE}"
SWAP = f"EXCHANGE TABLES posthog.{WRITER} AND posthog.{STANDBY}"
METADATA = f"""
SELECT name, toString(uuid) AS id, engine,
    if(engine IN ('Distributed','Buffer'), replaceAll(engine_full,' ',''), '') AS route,
    target_database, target_table, dependencies_table,
    (SELECT groupUniqArray(table) FROM system.distribution_queue
        WHERE database='posthog' AND table IN ('{WRITER}','{STANDBY}')) AS queues,
    (SELECT count() FROM system.databases WHERE name='posthog' AND engine='Atomic') AS atomic_db,
    (SELECT count() FROM system.replicas WHERE database='posthog' AND table='{DATA}'
        AND total_replicas=3 AND active_replicas=3 AND NOT is_readonly AND NOT is_session_expired
        AND zookeeper_path=concat('/clickhouse/tables/',getMacro('shard'),'/posthog.{DATA}_by_chain')) AS healthy,
    (SELECT countDistinct((shard_num, replica_num, host_name, port)) FROM system.clusters
        WHERE cluster IN ('ops','posthog_writable','posthog_migrations')) AS servers,
    (SELECT countDistinct(host_name) FROM system.clusters WHERE cluster='posthog_migrations') AS hosts,
    (SELECT count() FROM (
        SELECT shard_num, replica_num, host_name, port FROM system.clusters
        WHERE cluster IN ('ops','posthog_writable','posthog_migrations')
        GROUP BY shard_num, replica_num, host_name, port
        HAVING uniqExact(cluster)=3 AND replica_num BETWEEN 1 AND 3 AND port=9000
    )) AS matched
FROM system.tables
WHERE database='posthog' AND name IN ('{WRITER}','{STANDBY}','{DATA}','{BUFFER}','{VIEW}','{READER}')
SETTINGS log_queries=0, max_execution_time=10 FORMAT JSONEachRow
"""
COLUMNS = f"""
SELECT table, position, name, type, default_kind, default_expression FROM system.columns
WHERE database='posthog' AND table IN ('{WRITER}','{STANDBY}','{BUFFER}')
ORDER BY table, position SETTINGS log_queries=0, max_execution_time=10 FORMAT JSONEachRow
"""

Query = Callable[[str], str]


def inspect_archive(query: Query) -> dict[str, dict]:
    entries = [json.loads(line) for line in query(METADATA).splitlines()]
    tables = {r["name"]: r for r in entries}
    if set(tables) - {STANDBY} != {WRITER, BUFFER, DATA, VIEW, READER} or len(tables) != len(entries):
        raise ValueError("Expected the complete v3 query archive.")
    ids = {UUID(r["id"]) for r in entries}
    if len(ids) != len(tables) or any(not key.int for key in ids):
        raise ValueError("Expected unique table IDs.")
    writer = tables[WRITER]
    hosts = int(writer["hosts"])
    if (
        int(writer["atomic_db"]) != 1
        or int(writer["healthy"]) != 1
        or writer["queues"]
        or hosts < 3
        or hosts % 3
        or hosts != int(writer["servers"])
        or hosts != int(writer["matched"])
    ):
        raise ValueError("Check archive replication, queue and cluster membership.")
    view = tables[VIEW]
    if (
        tables[DATA]["engine"] != "ReplicatedAggregatingMergeTree"
        or not tables[BUFFER]["route"].startswith(f"Buffer('posthog','{DATA}',")
        or tables[READER]["route"] != f"Distributed('ops','posthog','{DATA}')"
        or view["engine"] != "MaterializedView"
        or view["target_database"] != "posthog"
        or view["target_table"] != WRITER
    ):
        raise ValueError("Unexpected archive destination.")
    for name in {WRITER, STANDBY} & tables.keys():
        row = tables[name]
        if row["route"] not in {LEGACY_ENGINE, ROUTED_ENGINE} or row["dependencies_table"]:
            raise ValueError("Unexpected archive writer.")
    if STANDBY in tables and tables[STANDBY]["route"] == writer["route"]:
        raise ValueError("Ambiguous archive writers.")
    columns: dict[str, list[dict]] = {}
    for line in query(COLUMNS).splitlines():
        column = json.loads(line)
        columns.setdefault(column.pop("table"), []).append(column)
    if (
        set(columns) != {WRITER, STANDBY, BUFFER} & tables.keys()
        or any(layout != columns[BUFFER] for layout in columns.values())
        or not any(c["name"] == "initial_query_id" and c["type"] == "String" for c in columns[BUFFER])
    ):
        raise ValueError("Archive writer columns differ from the buffer.")
    return tables


def switch_writer(query: Query, *, apply: bool = False, rollback: bool = False) -> str:
    if apply and rollback:
        raise ValueError("Choose one direction.")
    before = inspect_archive(query)
    if before[WRITER]["route"] == (LEGACY_ENGINE if rollback else ROUTED_ENGINE):
        return "unchanged"
    if not apply and not rollback:
        return "would_switch"
    if STANDBY not in before:
        if rollback:
            raise ValueError("No previous writer to restore.")
        query(CREATE)
    prepared = inspect_archive(query)
    if STANDBY not in prepared or any(prepared[name] != row for name, row in before.items()):
        raise ValueError("Archive metadata changed during preparation.")
    query(SWAP)
    after = inspect_archive(query)
    for name, row in prepared.items():
        target = {WRITER: STANDBY, STANDBY: WRITER}.get(name, name)
        if after[target] != {**row, "name": target}:
            raise ValueError("Unexpected table IDs after the exchange.")
    return "restored" if rollback else "switched"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--rollback", action="store_true")
    args = parser.parse_args()

    def query(sql: str) -> str:
        return subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(args.compose.resolve()),
                "exec",
                "-T",
                "clickhouse",
                "clickhouse-client",
                "--query",
                sql,
            ],
            text=True,
            capture_output=True,
            check=True,
            timeout=35,
        ).stdout

    try:
        action = switch_writer(query, apply=args.apply, rollback=args.rollback)
    except (ValueError, TypeError, KeyError, OSError, subprocess.SubprocessError):
        sys.stderr.write("Stopped. Inspect the archive tables, replication and pending writes before retrying.\n")
        return 1
    sys.stdout.write(json.dumps({"archive_writer": action}) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Check log and span expiration on every physical replica with a new project in the isolated lab."""

import json
import logging
import argparse
import ipaddress
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from tools.self_managed_deploy.cluster_probe import Lab, wait_for
from tools.self_managed_deploy.state_probe import require_lab

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot

logger = logging.getLogger(__name__)
PERIODS = {"logs": (30, 90), "tracing": (60, 120)}
EXPIRY_ROWS = """
SELECT 'logs' AS kind, getMacro('shard') AS shard, getMacro('replica') AS replica, service_name,
       dateDiff('second', timestamp, original_expiry_timestamp) AS seconds
FROM clusterAllReplicas('posthog_migrations', posthog.logs34)
WHERE team_id = {team:Int32} AND body = {marker:String} AND timestamp >= now() - INTERVAL 15 MINUTE
UNION ALL
SELECT 'tracing', getMacro('shard'), getMacro('replica'), service_name,
       dateDiff('second', timestamp, original_expiry_timestamp)
FROM clusterAllReplicas('posthog_migrations', posthog.trace_spans)
WHERE team_id = {team:Int32} AND name = concat('pilot-', {marker:String}) AND timestamp >= now() - INTERVAL 15 MINUTE
UNION ALL
SELECT 'logs', 'read', 'read', service_name, dateDiff('second', timestamp, original_expiry_timestamp)
FROM posthog.logs_distributed
WHERE team_id = {team:Int32} AND body = {marker:String} AND timestamp >= now() - INTERVAL 15 MINUTE
UNION ALL
SELECT 'tracing', 'read', 'read', service_name, dateDiff('second', timestamp, original_expiry_timestamp)
FROM posthog.trace_spans_distributed
WHERE team_id = {team:Int32} AND name = concat('pilot-', {marker:String}) AND timestamp >= now() - INTERVAL 15 MINUTE
"""
REPLICA_GROUPS = """
SELECT if(table = 'logs34', 'logs', 'tracing') AS kind, zookeeper_path AS path,
       getMacro('shard') AS shard, getMacro('replica') AS replica
FROM clusterAllReplicas('posthog_migrations', system.replicas)
WHERE database = 'posthog' AND table IN ('logs34', 'trace_spans') AND NOT is_readonly AND NOT is_session_expired
"""


def replica_groups(rows: list[dict], *, sharded: bool) -> dict[str, list[set[str]]]:
    result = {}
    for kind in PERIODS:
        paths: dict[str, set[str]] = {}
        by_shard: dict[str, set[str]] = {}
        replicas = set()
        for row in rows:
            if row["kind"] != kind:
                continue
            replica = row["replica"]
            if replica in replicas:
                raise ValueError(f"Duplicate {kind} replica.")
            replicas.add(replica)
            paths.setdefault(row["path"], set()).add(replica)
            by_shard.setdefault(row["shard"], set()).add(replica)
        if sorted(map(len, by_shard.values())) != [3, 3]:
            raise ValueError(f"Expected six active {kind} replicas across two shards.")
        expected = list(by_shard.values()) if sharded else [replicas]
        if set(map(frozenset, paths.values())) != set(map(frozenset, expected)):
            raise ValueError(f"Unexpected {kind} replication paths for this deployment.")
        result[kind] = expected
    return result


def check_expiry(
    rows: list[dict], default_service: str, matched_service: str, layout: dict[str, list[set[str]]]
) -> bool:
    expected_rows = sum(2 * (1 + len(layout[kind][0])) for kind in PERIODS)
    if len(rows) != expected_rows:
        return False
    for kind, periods in PERIODS.items():
        for service, days in zip((default_service, matched_service), periods, strict=True):
            copies = [row for row in rows if row["kind"] == kind and row["service_name"] == service]
            replicas = {row["replica"] for row in copies}
            if len(replicas) != len(copies) or "read" not in replicas or replicas - {"read"} not in layout[kind]:
                return False
            if any(int(row["seconds"]) != days * 86400 for row in copies):
                return False
    return True


def create_project(pilot: "Pilot", original_team: int, run: UUID) -> int:
    name = f"Retention check {run.hex}"
    try:
        project = pilot.request("/api/projects/", {"name": name}).json()
    finally:
        pilot.request("/api/users/@me/", {"set_current_team": str(original_team)}, method="PATCH")
    if project["name"] != name or project["id"] == original_team:
        raise RuntimeError("Expected a new project for the retention check.")
    if pilot.request("/api/users/@me/").json()["team"]["id"] != original_team:
        raise RuntimeError("Could not restore the administrator's selected project.")
    return int(project["id"])


def configure(pilot: "Pilot", team: int, service: str) -> None:
    root = f"/api/projects/{team}/"
    condition = {"type": "log_resource_attribute", "key": "service.name", "operator": "exact", "value": service}
    for kind, (default, matched) in PERIODS.items():
        data = {"retention_days": default}
        if kind == "logs":
            pilot.request(root, {"logs_settings": data}, method="PATCH")
        else:
            pilot.request(root + "tracing_config/", data, method="PATCH")
        config = {
            "retention_days": matched,
            "filter_group": {"type": "AND", "values": [{"type": "AND", "values": [condition]}]},
        }
        rule = pilot.request(
            root + f"{kind}/retention_rules/", {"name": "Keep service records", "enabled": True, "config": config}
        ).json()
        if not rule["enabled"] or rule["config"] != config:
            raise RuntimeError(f"Unexpected retention rule for {kind} in the test project.")
        logger.info(
            "%s retention configured for %d days by default and %d days for matching records.", kind, default, matched
        )


def verify(pilot: "Pilot", lab: Lab, team: int, run: UUID, *, sharded: bool) -> None:
    layout = replica_groups(lab.query(REPLICA_GROUPS), sharded=sharded)
    logger.info("Replica groups per table %d, copies per record %d.", len(layout["logs"]), len(layout["logs"][0]))
    default, matched = f"default-{run.hex}", f"matched-{run.hex}"
    token = pilot.request(f"/api/environments/{team}/").json()["api_token"]
    marker = uuid4().hex
    for service in (default, matched):
        pilot.capture_log(token, marker, service=service)
        pilot.capture_trace(token, marker, service=service)

    def replicated() -> bool:
        output = lab.compose(
            "exec",
            "-T",
            f"clickhouse-{lab.probe_node}",
            "clickhouse-client",
            f"--param_team={team}",
            f"--param_marker={marker}",
            "--format",
            "JSONEachRow",
            "--query",
            EXPIRY_ROWS,
        )
        rows = [json.loads(line) for line in output.splitlines()]
        return check_expiry(rows, default, matched, layout)

    wait_for("Confirmed log and span expiration on every replica and one logical read per record.", replicated)


def main() -> None:
    from tools.self_managed_deploy.pilot_smoke import Pilot

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--project", default="posthog-cluster-lab")
    parser.add_argument("--lab-address", required=True, type=ipaddress.IPv4Address)
    parser.add_argument("--sudo", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    lab = Lab(args.directory, args.project, args.sudo)
    require_lab(args.directory, args.project)
    pilot = Pilot(args.directory, args.lab_address)
    original, _ = pilot.login(False)
    run = uuid4()
    team = create_project(pilot, original, run)
    logger.info("Created isolated retention test project %d.", team)
    configure(pilot, team, f"matched-{run.hex}")
    web = json.loads((args.directory / "app.json").read_text())["services"]["web"]
    verify(pilot, lab, team, run, sharded=web["environment"].get("SELF_MANAGED_SHARD_LOGS_AND_TRACES") == "true")


if __name__ == "__main__":
    main()

"""Check the event catalog through the private lab load balancer."""

import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from tools.self_managed_deploy.cluster_probe import wait_for
from tools.self_managed_deploy.event_probe import capture_batch, query_by_id

if TYPE_CHECKING:
    from tools.self_managed_deploy.cluster_probe import Lab
    from tools.self_managed_deploy.pilot_smoke import Pilot

logger = logging.getLogger(__name__)
GROUP = "pilot_warehouse"


def _definition(rows: list[dict], name: str) -> dict | None:
    matches = [row for row in rows if row["name"] == name]
    if len(matches) > 1:
        raise RuntimeError("Found duplicate definitions for the pilot event or property.")
    return matches[0] if matches else None


def _usage_visible(row: dict) -> bool:
    usage = row.get("query_usage")
    if not usage or usage["total"] == 0:
        return False
    days = usage["daily"]
    if (
        usage["total"] != 1
        or len(days) != 30
        or len({day["date"] for day in days}) != 30
        or sum(day["count"] for day in days) != 1
        or any(day["count"] not in (0, 1) for day in days)
    ):
        raise RuntimeError("Expected one query in the 30 daily counts for this definition.")
    return True


def _replicated(rows: list[dict], event: str, marker: str) -> bool:
    hosts = {row["host"] for row in rows}
    if len(hosts) != len(rows) or any(
        (row["event"], row["distinct_id"], row["region"]) != (event, marker, "华南") for row in rows
    ):
        raise RuntimeError("The catalog event was duplicated or a property changed.")
    if len(hosts) < 3:
        return False
    if hosts not in ({"node-1", "node-2", "node-3"}, {"node-4", "node-5", "node-6"}):
        raise RuntimeError("Expected the catalog event on all three replicas of one shard.")
    return True


def check_definitions(pilot: "Pilot", lab: "Lab", team: int, token: str) -> None:
    if not pilot.is_cluster_lab:
        raise ValueError("Run the definition check only in the isolated lab.")
    project = f"/api/projects/{team}/"
    owner = pilot.request("/api/users/@me/").json()["id"]
    event_id = uuid4()
    marker = event_id.hex[:16]
    event = f"pilot_dispatch_{marker}"
    column = f"pilot_region_{marker}"
    capacity = f"pilot_capacity_{marker}"
    columns = ["event", "distinct_id", f"properties.{column}"]
    timestamp = datetime.now(UTC).isoformat(timespec="milliseconds")
    group_path = project + "groups_types/"

    def group_index() -> int | None:
        rows = pilot.request(group_path).json()
        matches = [row["group_type_index"] for row in rows if row["group_type"] == GROUP]
        if len(matches) > 1 or (not matches and len(rows) >= 5):
            raise RuntimeError("Expected one lab group type or a free group type slot.")
        return matches[0] if matches else None

    group_index()
    capture_batch(
        pilot,
        token,
        [
            {
                "event": event,
                "distinct_id": marker,
                "timestamp": timestamp,
                "uuid": str(event_id),
                "properties": {column: "华南"},
            },
            {
                "event": "$groupidentify",
                "distinct_id": marker,
                "timestamp": timestamp,
                "uuid": str(uuid4()),
                "properties": {
                    "$group_type": GROUP,
                    "$group_key": marker,
                    "$group_set": {capacity: 137},
                    "$process_person_profile": True,
                },
            },
        ],
    )
    wait_for("Registered the lab group type.", lambda: group_index() is not None, 90)
    index = group_index()

    def find(route: str, name: str, **params) -> dict | None:
        page = pilot.request(project + route + "/", params={"search": name, **params}).json()
        return _definition(page["results"], name)

    def ready() -> bool:
        group = find("property_definitions", capacity, type="group", group_type_index=index)
        if not group:
            return False
        if (group["type"], group["group_type_index"], group["property_type"], group["is_numerical"]) != (
            "group",
            index,
            "Numeric",
            True,
        ):
            raise RuntimeError("Group property type or index mismatch.")
        if find("property_definitions", capacity, type="event"):
            raise RuntimeError("A group property was returned as an event property.")
        return bool(find("event_definitions", event) and find("property_definitions", column, type="event"))

    wait_for("Found separate event and group properties.", ready, 90)
    ids = {}
    for route, name in (("event_definitions", event), ("property_definitions", column)):
        row = find(route, name)
        if not row or row.get("verified") is not False:
            raise RuntimeError("Expected a new, unverified definition.")
        ids[route] = str(UUID(row["id"]))
        path = f"{project}{route}/{ids[route]}/"
        changes = {"description": "发货区域", "verified": True, "tags": ["pilot-catalog"]}
        if route == "event_definitions":
            changes.update(owner=owner, primary_property=column, default_columns=columns)
        pilot.request(path, changes, method="PATCH")
        edited = find(route, name, verified="true")
        if (
            not edited
            or edited["description"] != changes["description"]
            or edited["tags"] != changes["tags"]
            or edited["verified_by"]["id"] != owner
        ):
            raise RuntimeError("Failed to persist definition metadata or verifier.")
        if route == "event_definitions" and (
            edited["owner"]["id"] != owner
            or edited["primary_property"] != column
            or edited["default_columns"] != columns
        ):
            raise RuntimeError("Failed to persist the event owner or display columns.")
    tags = pilot.request(project + "tag_definitions/", params={"search": "pilot-catalog"}).json()["results"]
    if not any(tag["name"] == "pilot-catalog" and tag["usage_count"] >= 2 for tag in tags):
        raise RuntimeError("The shared tag does not include both definitions.")

    def event_visible() -> bool:
        rows = query_by_id(
            lab,
            team,
            event_id,
            """
            SELECT hostName() AS host, event, distinct_id,
                   JSONExtractString(properties, concat('pilot_region_', distinct_id)) AS region
            FROM clusterAllReplicas('posthog_migrations', posthog.sharded_events)
            WHERE team_id = {team:Int64} AND uuid = {marker:UUID} AND timestamp > now() - INTERVAL 15 MINUTE
            """,
        )
        return _replicated(rows, event, marker)

    # A definition can arrive before the event. Polling Trends here would count as extra usage.
    wait_for("Replicated the catalog event before the single usage query.", event_visible, 90)
    query = {
        "kind": "TrendsQuery",
        "interval": "day",
        "dateRange": {"date_from": "-24h"},
        "series": [
            {
                "kind": "EventsNode",
                "event": event,
                "properties": [{"key": column, "type": "event", "operator": "exact", "value": ["华南"]}],
            }
        ],
    }
    result = pilot.request(project + "query/", {"query": query, "refresh": "force_blocking"}, timeout=65).json()
    if len(result["results"]) != 1 or sum(result["results"][0]["data"]) != 1:
        raise RuntimeError("Expected one matching event in the filtered trend.")
    for route, key in ids.items():
        path = f"{project}{route}/{key}/"
        wait_for(
            "Verified one query for this definition.",
            lambda path=path: _usage_visible(pilot.request(path, params={"include": "query_usage"}).json()),
            90,
        )
    key = ids["event_definitions"]
    for field in ("hidden", "verified"):
        change = pilot.request(
            project + "event_definitions/bulk_update_" + field + "/", {"ids": [key], field: True}
        ).json()
        current = pilot.request(f"{project}event_definitions/{key}/").json()
        if (
            change["updated"] != [{"id": key, field: True}]
            or change["skipped"]
            or current["hidden"] != (field == "hidden")
            or current["verified"] != (field == "verified")
        ):
            raise RuntimeError("Bulk changes did not preserve mutually exclusive definition states.")
    event_list = {"kind": "EventsQuery", "event": event, "select": current["default_columns"], "after": "-24h"}
    matching = pilot.request(project + "query/", {"query": event_list, "refresh": "force_blocking"}, timeout=65).json()
    if matching.get("results") != [[event, marker, "华南"]]:
        raise RuntimeError("The saved event columns did not return the original identity and region.")
    logger.info("Verified group typing, definition metadata, shared tags, query counts, bulk changes and event rows.")

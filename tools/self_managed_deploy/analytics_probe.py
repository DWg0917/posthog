"""Check seven project analytics results against three completed days of synthetic events."""

import logging
from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from tools.self_managed_deploy.cluster_probe import wait_for
from tools.self_managed_deploy.event_probe import capture_batch

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot

logger = logging.getLogger(__name__)


def _events(first: datetime, marker: str) -> list[dict]:
    steps = [
        (0, "a", "visit", 11),
        (0, "a", "visit", 13),
        (0, "a", "signup", 0),
        (0, "a", "checkout", 0),
        (0, "b", "visit", 21),
        (0, "b", "signup", 0),
        (0, "c", "visit", 33),
        (0, "d", "signup", 0),
        (1, "a", "visit", 9),
        (1, "a", "signup", 0),
        (1, "c", "signup", 0),
        (2, "a", "visit", 20),
        (2, "b", "visit", 30),
    ]
    return [
        {
            "uuid": str(uuid4()),
            "event": marker + action,
            "distinct_id": marker + person,
            "timestamp": (first + timedelta(days=days, minutes=index)).isoformat(timespec="milliseconds"),
            "properties": {
                "pilot_analytics": marker,
                "Region": "华东" if person in ("a", "b") else "西南",
                "amount": amount,
                "$process_person_profile": True,
                "$set": {"analysis_marker": marker},
            },
        }
        for index, (days, person, action, amount) in enumerate(steps)
    ]


def _arrived(events: list[dict], rows: list) -> bool:
    expected = {
        event["uuid"]: (
            event["event"],
            event["distinct_id"],
            event["properties"]["Region"],
            event["properties"]["amount"],
        )
        for event in events
    }
    creation_day = min(event["timestamp"] for event in events)[:10]
    people = {}
    missing_profiles = 0
    for event_id, action, identity, region, amount, person_id, profile_id, created in rows:
        if expected.pop(event_id, None) != (action, identity, region, amount):
            raise RuntimeError("An analytics event is missing, duplicated or has different properties.")
        if not UUID(person_id).int or people.setdefault(identity, person_id) != person_id:
            raise RuntimeError("The analytics events changed person IDs.")
        if profile_id in (None, "", str(UUID(int=0))) or created in (None, "", "1969-12-31", "1970-01-01"):
            missing_profiles += 1
        elif profile_id != person_id or created != creation_day:
            raise RuntimeError("An analytics profile has a different person ID or creation day.")
    if missing_profiles:
        logger.info("Waiting for the person join on %d analytics events.", missing_profiles)
    if expected or missing_profiles:
        return False
    if len(set(people.values())) != 4:
        raise RuntimeError("Expected four distinct people.")
    return True


def _queries(marker: str, first: datetime) -> dict[str, dict]:
    dates = {"date_from": first.date().isoformat(), "date_to": (first.date() + timedelta(days=2)).isoformat()}
    visit, signup, checkout = [
        {"kind": "EventsNode", "event": marker + name} for name in ("visit", "signup", "checkout")
    ]
    entity = {"kind": "EventsNode", "id": visit["event"], "type": "events"}
    daily = {"interval": "day", "series": [visit]}
    queries = {
        "trends": {
            "kind": "TrendsQuery",
            "interval": "day",
            "series": [visit, {**visit, "math": "dau"}, {**visit, "math": "sum", "math_property": "amount"}],
        },
        "regions": {
            "kind": "TrendsQuery",
            **daily,
            "breakdownFilter": {"breakdown": "Region", "breakdown_type": "event"},
        },
        "funnel": {
            "kind": "FunnelsQuery",
            "series": [visit, signup, checkout],
            "funnelsFilter": {"funnelWindowInterval": 1, "funnelWindowIntervalUnit": "hour"},
        },
        "retention": {
            "kind": "RetentionQuery",
            "retentionFilter": {
                "period": "Day",
                "retentionType": "retention_first_time",
                "totalIntervals": 3,
                "targetEntity": entity,
                "returningEntity": entity,
            },
        },
        "paths": {
            "kind": "PathsQuery",
            "properties": [{"type": "event", "key": "pilot_analytics", "value": marker, "operator": "exact"}],
            "pathsFilter": {"includeEventTypes": ["custom_event"], "stepLimit": 5},
        },
        "stickiness": {"kind": "StickinessQuery", **daily},
        "lifecycle": {"kind": "LifecycleQuery", **daily},
    }
    return {key: {**query, "dateRange": dates} for key, query in queries.items()}


def _check_results(marker: str, results: dict[str, list]) -> None:
    def require(name: str, actual: list, expected: list) -> None:
        if actual != expected:
            raise RuntimeError(
                f"Unexpected {name} results for the synthetic events. Expected {expected!r}, got {actual!r}."
            )

    require(
        "trends",
        sorted((r["order"], r["data"]) for r in results["trends"]),
        [(0, [4, 1, 2]), (1, [3, 1, 2]), (2, [78, 9, 50])],
    )
    require(
        "regions",
        sorted((r["breakdown_value"], r["data"]) for r in results["regions"]),
        [("华东", [3, 1, 2]), ("西南", [1, 0, 0])],
    )
    require(
        "funnel",
        [(r["name"], r["count"]) for r in results["funnel"]],
        [(marker + "visit", 3), (marker + "signup", 2), (marker + "checkout", 1)],
    )
    require(
        "retention",
        [[item["count"] for item in r["values"]] for r in results["retention"]],
        [[3, 1, 2], [0, 0, 0], [0, 0, 0]],
    )
    require(
        "paths",
        sorted((r["source"], r["target"], r["value"]) for r in results["paths"]),
        [(f"1_{marker}visit", f"2_{marker}signup", 3), (f"2_{marker}signup", f"3_{marker}checkout", 1)],
    )
    require("stickiness", [r["data"] for r in results["stickiness"]], [[1, 1, 1]])
    require(
        "lifecycle",
        sorted((r["status"], r["data"]) for r in results["lifecycle"]),
        [("dormant", [0, -2, 0]), ("new", [3, 0, 0]), ("resurrecting", [0, 0, 1]), ("returning", [0, 1, 1])],
    )


def check_analytics(pilot: "Pilot", team: int, token: str) -> None:
    if not pilot.is_cluster_lab:
        raise ValueError("Run the analytics check only in the isolated lab.")
    project = f"/api/projects/{team}/"
    zone = ZoneInfo(pilot.request(project).json()["timezone"])
    first = datetime.now(zone).replace(hour=12, minute=0, second=0, microsecond=0) - timedelta(days=3)
    marker = "pilot_ana_" + uuid4().hex + "_"
    events = _events(first, marker)

    def submit(query: dict) -> list:
        response = pilot.request(project + "query/", {"query": query, "refresh": "force_blocking"}, timeout=65).json()
        if response.get("error") or not isinstance(response.get("results"), list):
            raise RuntimeError(f"Failed to run {query['kind']} on the test project.")
        return response["results"]

    capture_batch(pilot, token, events)
    inputs = {
        "kind": "HogQLQuery",
        "query": (
            "SELECT toString(uuid), event, distinct_id, properties.Region, toInt(properties.amount), "
            "toString(person_id), toString(person.id), toString(toDate(person.created_at)) "
            "FROM events WHERE timestamp >= now() - INTERVAL 6 DAY AND properties.pilot_analytics = {marker} LIMIT 14"
        ),
        "values": {"marker": marker},
    }
    wait_for(
        "Verified 13 event IDs, properties and four profiles with their creation dates.",
        lambda: _arrived(events, submit(inputs)),
    )
    _check_results(marker, {name: submit(query) for name, query in _queries(marker, first).items()})
    logger.info("Verified trends, regions, funnel, retention, paths, stickiness and lifecycle in %s.", zone.key)

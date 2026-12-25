"""Exercise real-time cohort backfill and flag targeting in the isolated dual-app lab."""

import json
import time
import logging
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from tools.self_managed_deploy.cluster_probe import Lab, wait_for
from tools.self_managed_deploy.cohort_health import PREFIX, owner_node
from tools.self_managed_deploy.event_probe import capture_batch, query_by_id
from tools.self_managed_deploy.realtime_cohorts import PROCESSOR

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot

logger = logging.getLogger(__name__)


def _event(name: str, identity: str, when: datetime, *, action: bool = True, profile: bool = True) -> dict:
    return {
        "uuid": str(uuid4()),
        "timestamp": when.isoformat(timespec="milliseconds"),
        "distinct_id": identity,
        "event": name if action else name + "-control",
        "properties": {
            "Region": "pilot",
            "$process_person_profile": True,
            "$set": {"cohort_pilot": name if profile else name + "-control"},
        },
    }


def _stored(lab: Lab, team: int, event: dict) -> bool:
    rows = query_by_id(
        lab,
        team,
        UUID(event["uuid"]),
        """
        SELECT event, distinct_id, person_id, JSONExtractString(properties,'Region') AS region,
               timestamp < now() - INTERVAL 24 HOUR AS historical
        FROM posthog.events
        WHERE team_id={team:Int64} AND uuid={marker:UUID} AND timestamp>now()-INTERVAL 2 DAY LIMIT 2
    """,
    )
    if not rows:
        return False
    row = rows[0]
    if (
        len(rows) != 1
        or row["event"] != event["event"]
        or row["distinct_id"] != event["distinct_id"]
        or row["region"] != "pilot"
        or row["historical"] != 1
    ):
        raise RuntimeError("Unexpected historical cohort event in ClickHouse.")
    profiles = query_by_id(
        lab,
        team,
        UUID(row["person_id"]),
        """
        SELECT JSONExtractString(properties,'cohort_pilot') AS value FROM posthog.person FINAL
        WHERE team_id={team:Int64} AND id={marker:UUID} LIMIT 2
    """,
    )
    return profiles == [{"value": event["properties"]["$set"]["cohort_pilot"]}]


def _definition(name: str) -> dict:
    conditions = [
        {
            "key": name,
            "type": "behavioral",
            "value": "performed_event",
            "negation": False,
            "event_type": "events",
            "time_value": 7,
            "time_interval": "day",
        },
        {"type": "person", "key": "cohort_pilot", "value": [name], "operator": "exact"},
    ]
    return {
        "name": name,
        "is_static": False,
        "filters": {"properties": {"type": "OR", "values": [{"type": "AND", "values": conditions}]}},
        "realtime_enabled": True,
    }


def _wait_ready(pilot: "Pilot", path: str, name: str) -> None:
    deadline = time.monotonic() + 2100
    last_state = None
    while time.monotonic() < deadline:
        data = pilot.request(path).json()
        state = (data.get("realtime") or {}).get("state")
        if data["name"] != name or not data.get("realtime_enabled") or state not in ("building", "rebuilding", "ready"):
            raise RuntimeError(
                f"The cohort cannot finish preparing (state {state}). Check the project scope, trigger queues and seeders."
            )
        if state != last_state:
            logger.info("Real-time cohort %d is %s.", data["id"], state)
            last_state = state
        if state == "ready":
            return
        time.sleep(15)
    raise TimeoutError("Real-time cohort readiness took more than 35 minutes.")


def _check_flag(pilot: "Pilot", token: str, key: str, detail: str, expected: dict[str, bool]) -> None:
    def matches() -> bool:
        for identity, wanted in expected.items():
            result = pilot.request("/flags/", {"token": token, "distinct_id": identity}, params={"v": 2}).json()
            if result.get("errorsWhileComputingFlags"):
                raise RuntimeError("The SDK reported a flag evaluation error.")
            if result.get("flags", {}).get(key, {}).get("enabled") is not wanted:
                return False
        return True

    wait_for(f"Verified {len(expected)} cohort targeting decisions at the SDK endpoint.", matches)
    for identity, wanted in expected.items():
        result = pilot.request(detail + "test_evaluation/", {"distinct_id": identity}).json()
        if result.get("result") is not wanted:
            raise RuntimeError("The cohort flag returned different results at the SDK and test endpoints.")


def _same_person(pilot: "Pilot", team: int, aliases: tuple[str, str]) -> bool:
    people = set()
    for identity in aliases:
        page = pilot.request(f"/api/projects/{team}/persons/", params={"distinct_id": identity}).json()
        if page.get("next") or len(page["results"]) > 1:
            raise RuntimeError("An identifier resolved to more than one person.")
        if not page["results"]:
            return False
        person = page["results"][0]
        if set(person["distinct_ids"]) != set(aliases):
            return False
        people.add(UUID(str(person["uuid"])))
    return len(people) == 1


def _check_serving(pilot: "Pilot", team: int) -> None:
    for scope in ("projects", "environments"):
        config = pilot.request(f"/api/{scope}/{team}/").json().get("realtime_cohorts") or {}
        if config.get("access") != "serving" or "max_cohorts" not in config or config["max_cohorts"] is not None:
            raise RuntimeError(
                f"Expected real-time targeting without a cohort count cap in {scope}. Check the project scope and serving mode."
            )


def _current_owner(lab: Lab, node: int = 1) -> int | None:
    state = lab.compose(
        "exec",
        "-T",
        f"etcd-{node}",
        "etcdctl",
        "--endpoints=http://127.0.0.1:2379",
        "get",
        PREFIX,
        "--prefix",
        "-w",
        "json",
    )
    try:
        return owner_node(state)
    except KeyError:
        return None


def _state(compose: Callable[..., str], service: str) -> dict:
    result = json.loads(compose("ps", "--all", "--format", "json", service))
    if isinstance(result, list):
        [result] = result
    if result.get("Service") != service:
        raise RuntimeError("Expected a single processor container for the selected service.")
    return result


def _metric(compose: Callable[..., str], service: str, name: str) -> float:
    text = compose("exec", "-T", service, "curl", "-fsS", "--max-time", "4", "http://127.0.0.1:3323/metrics")
    for line in text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    raise RuntimeError(f"The processor did not report {name}.")


def checkpoint_reader(
    lab: Lab, node: int, services: set[str], compose: Callable[..., str]
) -> Callable[[], float] | None:
    if PROCESSOR not in services:
        return None
    owner = _current_owner(lab, node)
    if owner is None:
        raise RuntimeError("The cohort processor has no active lease.")
    primary = PROCESSOR if owner == 1 else "second-" + PROCESSOR

    def latest() -> float:
        if _current_owner(lab, node) != owner:
            raise RuntimeError("The cohort lease changed during the data outage.")
        return _metric(compose, primary, "checkpoint_last_upload_timestamp_seconds")

    return latest


def _during_outage(
    pilot: "Pilot", lab: Lab, team: int, compose: Callable[..., str], publish: Callable[[], None]
) -> None:
    owner = _current_owner(lab)
    if owner is None:
        raise RuntimeError("Wait for an active cohort processor before testing failover.")
    services = {1: PROCESSOR, 2: "second-" + PROCESSOR}
    primary, standby = services[owner], services[3 - owner]
    for name in services.values():
        status = _state(compose, name)
        if status.get("State") != "running" or status.get("Health") != "healthy":
            raise RuntimeError("Both cohort processors must be healthy before testing failover.")
    timestamp = "checkpoint_last_upload_timestamp_seconds"
    previous = _metric(compose, primary, timestamp)
    wait_for(
        "The active processor uploaded a new checkpoint.", lambda: _metric(compose, primary, timestamp) > previous, 120
    )
    if _current_owner(lab) != owner:
        raise RuntimeError("Cohort ownership changed before the test.")
    started = time.monotonic()
    try:
        compose("stop", "--timeout", "0", primary, timeout=40)
        stopped = _state(compose, primary)
        if stopped.get("State") != "exited" or stopped.get("ExitCode") != 137:
            raise RuntimeError("Could not confirm an abrupt processor exit.")
        publish()

        def recovered() -> bool:
            if pilot.request("/api/users/@me/").json()["team"]["id"] != team:
                raise RuntimeError("The project session changed during failover.")
            if _current_owner(lab) != 3 - owner:
                return False
            try:
                status = compose(
                    "exec",
                    "-T",
                    standby,
                    "curl",
                    "-s",
                    "--max-time",
                    "3",
                    "-o",
                    "/dev/null",
                    "-w",
                    "%{http_code}",
                    "http://127.0.0.1:3323/_ready",
                )
            except subprocess.CalledProcessError as error:
                if error.returncode in (7, 28):
                    return False
                raise
            return status.strip() == "200"

        wait_for("The standby acquired the lease and became ready.", recovered, 210)
        if (
            _metric(compose, standby, 'checkpoint_restore_total{source="s3"}') < 1
            or _metric(compose, standby, "checkpoint_restore_blocked") != 0
        ):
            raise RuntimeError("The new owner did not confirm a completed restore from object storage.")
        logger.info("Cohort processing resumed in %.1fs.", time.monotonic() - started)
    finally:
        compose("start", primary, timeout=110)
        wait_for(
            "The original processor is healthy again.", lambda: _state(compose, primary).get("Health") == "healthy"
        )
    if _current_owner(lab) != 3 - owner:
        raise RuntimeError("The returning processor displaced the active lease holder.")


def check_realtime_cohorts(
    pilot: "Pilot", lab: Lab, team: int, token: str, *, failover_compose: Callable[..., str] | None = None
) -> None:
    if not pilot.is_cluster_lab:
        raise ValueError("Use only a disposable cluster lab for the real-time cohort probe.")
    _check_serving(pilot, team)
    name = "pilot-cohort-" + uuid4().hex
    root = f"/api/projects/{team}"
    when = datetime.now(UTC) - timedelta(days=1, minutes=5)
    events = [
        _event(name, name + "-match", when),
        _event(name, name + "-event-only", when, profile=False),
        _event(name, name + "-profile-only", when, action=False),
    ]
    capture_batch(pilot, token, events)
    wait_for(
        "Found the historical events and profiles before creating the cohort.",
        lambda: all(_stored(lab, team, event) for event in events),
    )
    created = pilot.request(f"{root}/cohorts/", _definition(name)).json()
    cohort = created["id"]
    path = f"{root}/cohorts/{cohort}/"
    try:
        _wait_ready(pilot, path, name)
        key = "pilot-ready-" + uuid4().hex
        groups = [{"properties": [{"type": "cohort", "key": "id", "value": cohort}], "rollout_percentage": 100}]
        flag = pilot.request(f"{root}/feature_flags/", {"key": key, "filters": {"groups": groups}}).json()
        detail = f"{root}/feature_flags/{flag['id']}/"
        try:
            expected = {event["distinct_id"]: idx == 0 for idx, event in enumerate(events)}
            _check_flag(pilot, token, key, detail, expected)
            live = name + "-live"

            def publish() -> None:
                capture_batch(pilot, token, [_event(name, live, datetime.now(UTC))])

            if failover_compose is not None:
                _during_outage(pilot, lab, team, failover_compose, publish)
            else:
                publish()
            _check_flag(pilot, token, key, detail, {**expected, live: True})
            if failover_compose is not None:
                source, target = events[0]["distinct_id"], events[2]["distinct_id"]
                merge = _event("$identify", target, datetime.now(UTC))
                merge["properties"] = {"$anon_distinct_id": source, "$process_person_profile": True, "Region": "pilot"}
                capture_batch(pilot, token, [merge])
                wait_for(
                    "Both identifiers resolve to one person after recovery.",
                    lambda: _same_person(pilot, team, (source, target)),
                )
                _check_flag(pilot, token, key, detail, {**expected, target: True, live: True})
                capture_batch(pilot, token, [_event(name, target, datetime.now(UTC), action=False, profile=False)])
                _check_flag(pilot, token, key, detail, {**expected, source: False, target: False, live: True})
                logger.info("Both identifiers followed the surviving profile when it left the cohort.")
        finally:
            pilot.request(detail, {"deleted": True}, method="PATCH")
    finally:
        if created.get("realtime_enabled"):
            pilot.request(path + "realtime/", {"enabled": False})
        pilot.request(path, {"deleted": True}, method="PATCH")

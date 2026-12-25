"""Exercise the local workflow scheduler and event subscriptions in an isolated dual-app lab."""

import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from tools.self_managed_deploy.cluster_health import group_summary
from tools.self_managed_deploy.cluster_probe import Lab, wait_for
from tools.self_managed_deploy.event_probe import capture_event, event_ready, query_by_id

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot


def _exit(name: str) -> dict:
    return {"id": name, "name": name, "type": "exit", "config": {"reason": name}}


def _filter(event: str) -> dict:
    return {"events": [{"id": event, "name": event, "type": "events", "order": 0}]}


def _graph(marker: str, *, schedule: bool) -> dict:
    trigger = {"type": "schedule"} if schedule else {"type": "event", "filters": _filter("probe_start_" + marker)}
    actions = [{"id": "trigger_node", "name": "Trigger", "type": "trigger", "config": trigger}]
    edges = [{"from": "trigger_node", "to": "exit_node" if schedule else "wait_node", "type": "continue"}]
    if not schedule:
        actions.extend(
            [
                {
                    "id": "wait_node",
                    "name": "Wait",
                    "type": "wait_until_condition",
                    "config": {
                        "events": [{"filters": _filter("probe_resume_" + marker)}],
                        "condition": {"filters": None},
                        "max_wait_duration": "5m",
                    },
                },
                _exit("timeout"),
            ]
        )
        edges.extend(
            [
                {"from": "wait_node", "to": "exit_node", "type": "branch", "index": 0},
                {"from": "wait_node", "to": "timeout", "type": "continue"},
            ]
        )
    actions.append(_exit("exit_node"))
    return {"name": f"Pilot {trigger['type']} {marker}", "status": "active", "actions": actions, "edges": edges}


@contextmanager
def _active(pilot: "Pilot", team: int, graph: dict) -> Iterator[str]:
    collection = f"/api/projects/{team}/hog_flows"
    created = pilot.request(collection, graph).json()
    path = f"{collection}/{UUID(created['id'])}"
    try:
        if created["status"] != "active":
            raise RuntimeError("The pilot workflow did not start.")
        yield path
    finally:
        if pilot.request(path + "/", {"status": "archived"}, method="PATCH").json()["status"] != "archived":
            raise RuntimeError("Could not archive the pilot workflow.")


def _invocation(pilot: "Pilot", path: str) -> dict[str, Any] | None:
    rows = pilot.request(path + "/invocation_results/").json()
    if not rows:
        return None
    if len(rows) != 1:
        raise RuntimeError("Expected exactly one execution for the pilot workflow.")
    row = rows[0]
    if row["status"] not in {"running", "succeeded"} or row["attempts"] != 0 or row["is_retry"]:
        raise RuntimeError("The pilot workflow failed or retried.")
    return row


def _metrics_ready(lab: Lab, team: int, path: str, *, schedule: bool) -> bool:
    rows = query_by_id(
        lab,
        team,
        UUID(path.rsplit("/", 1)[1]),
        """
        SELECT instance_id, metric_name, sum(count) AS total
        FROM posthog.app_metrics2
        WHERE team_id={team:Int64} AND app_source='hog_flow' AND app_source_id={marker:String}
          AND metric_name IN ('triggered','succeeded','failed')
        GROUP BY instance_id, metric_name
    """,
    )
    counts = {(row["instance_id"], row["metric_name"]): int(row["total"]) for row in rows}
    expected = {("", "triggered"), ("", "succeeded"), ("exit_node", "succeeded")}
    if not schedule:
        expected.add(("wait_node", "succeeded"))
    if counts.keys() - expected or any(value != 1 for value in counts.values()):
        raise RuntimeError("Duplicate workflow metrics or unexpected exit branch.")
    return counts.keys() == expected


def _matcher_passed(lab: Lab, team: int, event_id: UUID) -> bool:
    rows = query_by_id(
        lab,
        team,
        event_id,
        """
        SELECT _partition, _offset FROM posthog.events_json_recent
        WHERE team_id={team:Int64} AND uuid={marker:UUID} AND timestamp > now() - INTERVAL 15 MINUTE
        LIMIT 2
    """,
    )
    if not rows:
        return False
    if len(rows) != 1:
        raise RuntimeError("Duplicate event in the recent Kafka offsets table.")
    group = "cdp-hogflow-subscription-matcher-consumer"
    report = lab.kafka("group", "describe", group)
    if group_summary(report).get(group, ())[:2] != ("Stable", 2):
        return False
    for line in report.splitlines():
        fields = line.split()
        if len(fields) >= 6 and fields[:2] == ["clickhouse_events_json", str(rows[0]["_partition"])]:
            return fields[2].isdigit() and int(fields[2]) > int(rows[0]["_offset"])
    return False


def _event_wait(pilot: "Pilot", lab: Lab, team: int, token: str, marker: str) -> None:
    with _active(pilot, team, _graph(marker, schedule=False)) as path:
        # Both plugin workers need the new flow before the one-shot trigger arrives.
        time.sleep(10)
        user = "probe_" + marker + "_a"
        other = "probe_" + marker + "_b"
        start = "probe_start_" + marker
        resume = "probe_resume_" + marker
        first = capture_event(pilot, token, start, user, workflow=True)
        wait_for("The event-triggered workflow started.", lambda: bool(_invocation(pilot, path)))
        parked = _invocation(pilot, path)
        if not parked or parked["status"] != "running" or parked["distinct_id"] != user:
            raise RuntimeError("The event workflow did not wait for its owner.")
        wrong = capture_event(pilot, token, resume, other, workflow=True)
        wait_for("The other user's event arrived.", lambda: event_ready(lab, team, wrong, (resume, other)))
        wait_for("The matcher committed the other user's event.", lambda: _matcher_passed(lab, team, wrong))
        time.sleep(5)
        current = _invocation(pilot, path)
        if not current or current["status"] != "running" or current["invocation_id"] != parked["invocation_id"]:
            raise RuntimeError("An unrelated event woke the pilot workflow.")
        matched = capture_event(pilot, token, resume, user, workflow=True)

        def done() -> bool:
            row = _invocation(pilot, path)
            if not row or row["status"] != "succeeded":
                return False
            if row["invocation_id"] != parked["invocation_id"] or row["distinct_id"] != user:
                raise RuntimeError("A different workflow execution completed.")
            return _metrics_ready(lab, team, path, schedule=False)

        wait_for("The matching event resumed the same workflow once.", done, timeout=120)
        wait_for("The matcher committed the matching event.", lambda: _matcher_passed(lab, team, matched))
        wait_for(
            "Each pilot event arrived once with its Region.",
            lambda: all(
                event_ready(lab, team, event_id, expected)
                for event_id, expected in ((first, (start, user)), (wrong, (resume, other)), (matched, (resume, user)))
            ),
        )


def check_workflows(pilot: "Pilot", lab: Lab, team: int, token: str) -> None:
    marker = uuid4().hex
    with _active(pilot, team, _graph(marker, schedule=True)) as path:
        start = (datetime.now(UTC) + timedelta(seconds=90)).replace(microsecond=0)
        schedule = pilot.request(
            path + "/schedules/",
            {
                "starts_at": start.isoformat(),
                "rrule": "FREQ=DAILY;COUNT=1",
                "timezone": "UTC",
                "variables": {},
            },
        ).json()
        schedule_id = str(UUID(schedule["id"]))
        _event_wait(pilot, lab, team, token, marker)

        def completed() -> bool:
            schedules = pilot.request(path + "/schedules/").json()
            current = next(row for row in schedules if row["id"] == schedule_id)
            result = _invocation(pilot, path)
            if not result or result["status"] != "succeeded" or current["status"] != "completed":
                return False
            if current["next_run_at"] or datetime.now(UTC) < start:
                raise RuntimeError("A single-run workflow was rescheduled or fired too early.")
            return _metrics_ready(lab, team, path, schedule=True)

        wait_for("The one-time schedule finished and reported one result.", completed, timeout=240)
        first = _invocation(pilot, path)
        # A second beat tick must not claim the completed schedule.
        time.sleep(65)
        if not completed() or first != _invocation(pilot, path):
            raise RuntimeError("The completed schedule changed at the next scheduler tick.")

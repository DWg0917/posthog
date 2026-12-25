"""Capture and verify synthetic events inside an isolated lab."""

import json
import time
import logging
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from tools.self_managed_deploy.cluster_probe import READ_TABLES, REPLICA_TABLES, Lab, check_replicas, wait_for

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot


logger = logging.getLogger(__name__)


def query_by_id(lab: Lab, team: int, marker: UUID, sql: str) -> list[dict]:
    data = lab.compose(
        "exec",
        "-T",
        f"clickhouse-{lab.probe_node}",
        "clickhouse-client",
        f"--param_team={team}",
        f"--param_marker={marker}",
        "--format",
        "JSONEachRow",
        "--query",
        sql,
    )
    return [json.loads(line) for line in data.splitlines()]


def capture_event(pilot: "Pilot", token: str, name: str, distinct_id: str, *, workflow: bool = False) -> UUID:
    now = datetime.now(UTC).isoformat(timespec="milliseconds")
    event_id = uuid4()
    event = {
        "event": name,
        "timestamp": now,
        "uuid": str(event_id),
        "distinct_id": distinct_id,
        "properties": {
            "Region": "pilot",
            "$process_person_profile": workflow,
            **({"$set": {"workflow_test": True}} if workflow else {}),
        },
    }
    capture_batch(pilot, token, [event])
    return event_id


def capture_batch(pilot: "Pilot", token: str, events: list[dict]) -> str | None:
    now = datetime.now(UTC).isoformat(timespec="milliseconds")
    response = pilot.request(
        "/i/v1/analytics/events",
        {"created_at": now, "batch": events},
        headers={
            "Authorization": f"Bearer {token}",
            "PostHog-Sdk-Info": "posthog-pilot/1.0",
            "PostHog-Request-Id": str(uuid4()),
            "PostHog-Request-Timestamp": now,
            "PostHog-Attempt": "1",
        },
    )
    result = response.json()
    if any(result["results"][event["uuid"]]["result"] not in ("ok", "warning") for event in events):
        raise RuntimeError("The pilot event was refused.")
    return response.headers.get("X-Lab-Capture")


def event_ready(lab: Lab, team: int, event_id: UUID, expected: tuple[str, str]) -> bool:
    rows = query_by_id(
        lab,
        team,
        event_id,
        """
        SELECT event, distinct_id, JSONExtractString(properties,'Region') AS region
        FROM posthog.events
        WHERE team_id={team:Int64} AND uuid={marker:UUID} AND timestamp > now() - INTERVAL 15 MINUTE
        LIMIT 2
    """,
    )
    if not rows:
        return False
    if rows != [{"event": expected[0], "distinct_id": expected[1], "region": "pilot"}]:
        raise RuntimeError("A pilot event was duplicated or its properties changed.")
    return True


class CaptureWindow:
    """Send events through capture while a lab service changes state, then reconcile their identities."""

    def __init__(self, pilot: "Pilot", team: int, token: str, *, interval: float = 1.0) -> None:
        if not pilot.is_cluster_lab or team <= 0 or not token:
            raise ValueError("Use a test project in a disposable lab.")
        self.interval = interval
        self.pilot = pilot
        self.team = team
        self.token = token
        self.marker = uuid4()
        self.expected: dict[str, str] = {}
        self.upstreams: Counter[str] = Counter()
        self.rejected = 0
        self.longest = 0.0

    def send(self) -> str | None:
        now = datetime.now(UTC).isoformat(timespec="milliseconds")
        batch = []
        for _ in range(6):
            event_id = str(uuid4())
            person = f"pilot-{self.marker.hex}-{len(self.expected)}"
            self.expected[event_id] = person
            batch.append(
                {
                    "event": f"pilot_handoff_{self.marker}",
                    "timestamp": now,
                    "uuid": event_id,
                    "distinct_id": person,
                    "properties": {"Region": "pilot", "$process_person_profile": False},
                }
            )
        start = time.monotonic()
        try:
            upstream = capture_batch(self.pilot, self.token, batch)
            if upstream:
                self.upstreams[upstream] += 1
            return upstream
        finally:
            self.longest = max(self.longest, time.monotonic() - start)

    def during(self, operation: Callable[[], None]) -> None:
        self.send()
        with ThreadPoolExecutor(max_workers=1) as executor:
            task = executor.submit(operation)
            while True:
                try:
                    self.send()
                except Exception as error:
                    self.rejected += 1
                    logger.warning("Capture request failed during the transition (%s).", type(error).__name__)
                if wait([task], timeout=self.interval).done:
                    break
            task.result()
        self.send()
        logger.info(
            "Submitted %d events across the transition. Failed batches %d, slowest request %.2fs.",
            len(self.expected),
            self.rejected,
            self.longest,
        )

    def visible(self, lab: Lab, *, replicas: bool = False) -> bool:
        if not self.expected:
            return False
        for table in REPLICA_TABLES if replicas else READ_TABLES:
            source = f"clusterAllReplicas('posthog_migrations',posthog.{table})" if replicas else f"posthog.{table}"
            rows = query_by_id(
                lab,
                self.team,
                self.marker,
                f"""
                SELECT getMacro('shard') AS shard, hostName() AS replica, toString(uuid) AS id, distinct_id AS person
                FROM {source}
                WHERE team_id={{team:Int64}} AND event=concat('pilot_handoff_',toString({{marker:UUID}}))
                    AND timestamp >= now() - INTERVAL 1 HOUR
                SETTINGS skip_unavailable_shards = 0
                """,
            )
            if replicas:
                if not check_replicas(rows, self.expected):
                    return False
            elif Counter((row["id"], row["person"]) for row in rows) != Counter(self.expected.items()):
                return False
        return True

    def verify(self, lab: Lab, *, replicas: bool = False) -> None:
        if self.rejected:
            raise RuntimeError(f"{self.rejected} capture requests failed during the transition.")
        target = "all six replicas" if replicas else "distributed reads"
        wait_for(
            f"Matched {len(self.expected)} captured event IDs and identities in all three tables via {target}.",
            lambda: self.visible(lab, replicas=replicas),
        )

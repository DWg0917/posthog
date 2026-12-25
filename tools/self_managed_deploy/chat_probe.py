"""Check local reporting, isolated model calls and chat replay in the dual-app lab."""

import re
import json
import logging
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from tools.self_managed_deploy.chat_fixture import (
    ANALYSIS_ANSWER,
    ANALYSIS_PROMPT,
    COMPARISON_ANSWER,
    COMPARISON_PROMPT,
    FIRST_ANSWER,
    FIRST_PROMPT,
)
from tools.self_managed_deploy.cluster_probe import Lab, wait_for
from tools.self_managed_deploy.event_probe import capture_batch, capture_event, event_ready, query_by_id

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot


logger = logging.getLogger(__name__)


def checked_turn(pilot: "Pilot", base: str, conversation: UUID, prompt: str) -> str:
    body = {"content": prompt, "conversation": str(conversation), "trace_id": str(uuid4())}

    def send(payload: dict) -> tuple[str, str]:
        response = pilot.request(base, payload)
        if not response.headers.get("Content-Type", "").startswith("text/event-stream"):
            raise RuntimeError("Chat did not return a stream.")
        frames = [json.loads(line[6:]) for line in response.content.splitlines() if line.startswith(b"data: ")]
        if not frames or frames[-1].get("type") != "ai" or not frames[-1].get("content"):
            raise RuntimeError("Chat did not finish the requested turn.")
        return str(UUID(frames[-1]["id"])), frames[-1]["content"]

    result = send(body)
    if send(body) != result or send({"conversation": str(conversation), "content": None}) != result:
        raise RuntimeError("Retry or reconnect produced a different assistant message.")
    return result[1]


def check_report(text: str, *, analysis: bool) -> None:
    rows = re.findall(r"^\| (\d{4}-\d\d-\d\d) \| (\d+) \| (\d+) \|$", text, re.MULTILINE)
    if (
        len(rows) != 2
        or date.fromisoformat(rows[1][0]) - date.fromisoformat(rows[0][0]) != timedelta(days=1)
        or sorted(row[1:] for row in rows) != [("0", "0"), ("1", "1")]
        or text.count(ANALYSIS_ANSWER) != int(analysis)
        or (analysis and not text.endswith("\n\n" + ANALYSIS_ANSWER))
    ):
        raise RuntimeError("Expected two consecutive days with a single matching event and one distinct ID.")


def check_comparison(text: str, *, analysis: bool) -> None:
    rows = re.findall(r"^\| (\d{4}-\d\d-\d\d) – (\d{4}-\d\d-\d\d) \| (\d+) \| (\d+) \|$", text, re.MULTILINE)
    if [row[2:] for row in rows] != [("1", "1"), ("3", "2")]:
        raise RuntimeError("Expected one event in the first period and three events from two IDs in the second.")
    start, end, next_start, next_end = [date.fromisoformat(value) for row in rows for value in row[:2]]
    if (
        end - start != timedelta(days=2)
        or next_start - end != timedelta(days=1)
        or next_end - next_start != timedelta(days=2)
        or "| 变化 | +2 (+200.0%) | +1 (+100.0%) |" not in text
        or text.count(COMPARISON_ANSWER) != int(analysis)
        or (analysis and not text.endswith("\n\n" + COMPARISON_ANSWER))
    ):
        raise RuntimeError("Expected adjacent full three-day periods, exact changes and the requested analysis.")


def capture_comparison(pilot: "Pilot", lab: Lab, team: int, token: str) -> str:
    marker = uuid4()
    name = f"pilot_compare_{marker}"
    now = datetime.now(UTC)
    events = [
        {
            "event": name,
            "uuid": str(uuid4()),
            "timestamp": (now - timedelta(days=days, hours=6)).isoformat(timespec="milliseconds"),
            "distinct_id": f"pilot_{marker}_{actor}",
            "properties": {"$process_person_profile": False},
        }
        for days, actor in ((4, 1), (2, 1), (1, 1), (1, 2))
    ]
    capture_batch(pilot, token, events)

    def ready() -> bool:
        rows = query_by_id(
            lab,
            team,
            marker,
            """
            SELECT toString(uuid) AS id, distinct_id
            FROM posthog.events
            WHERE team_id = {team:Int64} AND timestamp > now() - INTERVAL 7 DAY
              AND event = concat('pilot_compare_', toString({marker:UUID}))
            LIMIT 5
            """,
        )
        return len(rows) == len(events) and {r["id"]: r["distinct_id"] for r in rows} == {
            e["uuid"]: e["distinct_id"] for e in events
        }

    wait_for("All four comparison events arrived with the expected IDs.", ready)
    return name


def check_analysis(pilot: "Pilot", lab: Lab, team: int, token: str) -> None:
    conversation = uuid4()
    event = "pilot_analysis_" + conversation.hex
    identity = "pilot_" + uuid4().hex
    marker = capture_event(pilot, token, event, identity)
    wait_for("The report event arrived.", lambda: event_ready(lab, team, marker, (event, identity)))
    base = f"/api/projects/{team}/conversations/"
    path = f"{base}{conversation}/"
    history = []
    try:
        for analyze in (False, True):
            prompt = f"/分析 2天 {event}\n{ANALYSIS_PROMPT}" if analyze else f"/事件 2天 {event}"
            content = checked_turn(pilot, base, conversation, prompt)
            check_report(content, analysis=analyze)
            history.extend([prompt, content])
        comparison = capture_comparison(pilot, lab, team, token)
        for analyze in (False, True):
            prompt = (
                f"/对比分析 3天 {comparison}\n{COMPARISON_PROMPT}" if analyze else f"对比最近3天的“{comparison}”事件量"
            )
            content = checked_turn(pilot, base, conversation, prompt)
            check_comparison(content, analysis=analyze)
            history.extend([prompt, content])
        if checked_turn(pilot, base, conversation, FIRST_PROMPT) != FIRST_ANSWER:
            raise RuntimeError("Ordinary chat included a previous analytics turn.")
        detail = pilot.request(path).json()
        history.extend([FIRST_PROMPT, FIRST_ANSWER])
        if detail["status"] != "idle" or [item["content"] for item in detail["messages"]] != history:
            raise RuntimeError("Unexpected message history after replaying the report.")
    finally:
        pilot.request(path, method="DELETE")
    logger.info(
        "Verified daily counts, period comparisons, aggregate-only analysis and private history after retry and reconnect."
    )

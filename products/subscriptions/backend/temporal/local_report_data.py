from __future__ import annotations

import re
import json
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from posthog.hogql import ast
from posthog.hogql.constants import HogQLGlobalSettings
from posthog.hogql.query import execute_hogql_query

from posthog.clickhouse.query_tagging import Feature, Product, tags_context
from posthog.clickhouse.workload import Workload
from posthog.dataclasses import frozen
from posthog.llm.local_context import as_untrusted_data
from posthog.security.llm_prompt_sanitization import sanitize_user_text

from products.subscriptions.backend.logic.report_prompts import sanitize_prompt
from products.subscriptions.backend.models.subscription import Subscription
from products.subscriptions.backend.temporal.ai_subscription.delivery import _last_scheduled_report_cutoff
from products.subscriptions.backend.temporal.insight_snapshot import build_insight_delivery_snapshot
from products.subscriptions.backend.temporal.results_summarizer import (
    build_results_summary,
    last_period_is_incomplete,
    uses_generic_results_summary,
)

if TYPE_CHECKING:
    from products.access_control.backend.facade.user_access_control import UserAccessControl
    from products.dashboards.backend.facade.contracts import DashboardInsightTileSummary, DashboardSummary
    from products.product_analytics.backend.facade.models import Insight

TOTALS = """
SELECT countIf(timestamp >= {start}), uniqExactIf(person_id, timestamp >= {start}),
       countIf(timestamp < {start}), uniqExactIf(person_id, timestamp < {start})
FROM events WHERE timestamp >= {previous} AND timestamp < {stop}
"""
TOP_EVENTS = """
SELECT event, countIf(timestamp >= {start}) AS current_count, uniqExactIf(person_id, timestamp >= {start}),
              countIf(timestamp < {start}), uniqExactIf(person_id, timestamp < {start})
FROM events WHERE timestamp >= {previous} AND timestamp < {stop}
GROUP BY event HAVING current_count > 0 ORDER BY current_count DESC, event LIMIT 51
"""
MISSING_EVENTS = """
SELECT event, count() AS prior_count
FROM events WHERE timestamp >= {previous} AND timestamp < {stop}
GROUP BY event HAVING countIf(timestamp >= {start}) = 0 ORDER BY prior_count DESC, event LIMIT 51
"""
ROW_LIMIT = 50
REQUESTED_EVENT = re.compile(
    r'(?:事件|\bevent\b)(?:[ \t]*"([^"\r\n]{1,200})"|[ \t]*“([^”\r\n]{1,200})”|[ \t]+([a-zA-Z0-9_.$:-]{1,200}))[ \t]*[。？！?!]?\Z',
    re.IGNORECASE,
)


@frozen
class ReportWindow:
    previous: datetime
    start: datetime
    stop: datetime


@frozen
class ReportInsight:
    insight: Insight
    dashboard: DashboardSummary | None = None
    tile: DashboardInsightTileSummary | None = None


@frozen
class ReportData:
    evidence: str
    window_end: datetime
    steps: int


def report_window(subscription: Subscription, as_of: datetime) -> ReportWindow:
    now = as_of.astimezone(subscription.team.timezone_info)
    stop = now
    mode = subscription.ai_window_mode
    days = subscription.ai_window_start_days_ago or subscription.ai_report_window_days
    start = now - timedelta(days=days)
    if mode == Subscription.AIWindowMode.SINCE_LAST_SENT:
        cutoff = _last_scheduled_report_cutoff(subscription)
        if cutoff is not None:
            if cutoff.utcoffset() is None or cutoff.astimezone(UTC) >= as_of.astimezone(UTC):
                raise ValueError("Invalid last scheduled report time.")
            # Two deliveries can have the same wall time when the clock goes back.
            elapsed = as_of.astimezone(UTC) - cutoff.astimezone(UTC)
            previous = (cutoff.astimezone(UTC) - elapsed).astimezone(now.tzinfo)
            return ReportWindow(previous=previous, start=cutoff.astimezone(now.tzinfo), stop=stop)
    elif mode == Subscription.AIWindowMode.DAYS_AGO_RANGE:
        stop = now - timedelta(days=subscription.ai_window_end_days_ago or 0)
    if start.astimezone(UTC) >= stop.astimezone(UTC):
        raise ValueError("Invalid report window.")
    previous = start - (stop - start)
    return ReportWindow(previous=previous, start=start, stop=stop)


def _query(
    query: str,
    subscription: Subscription,
    access: UserAccessControl,
    window: ReportWindow,
    *,
    requested: str | None = None,
) -> list[Any]:
    with tags_context(product=Product.MAX_AI, feature=Feature.POSTHOG_AI):
        response = execute_hogql_query(
            query,
            team=subscription.team,
            user=subscription.created_by,
            user_access_control=access,
            workload=Workload.OFFLINE,
            placeholders={
                "previous": ast.Constant(value=window.previous),
                "start": ast.Constant(value=window.start),
                "stop": ast.Constant(value=window.stop),
                **({"requested": ast.Constant(value=requested)} if requested is not None else {}),
            },
            settings=HogQLGlobalSettings(max_execution_time=25, max_memory_usage=536870912, read_overflow_mode="throw"),
        )
    if response.error or response.hasMore or response.results is None:
        raise ValueError("Incomplete event report.")
    return response.results


def _comparison(current: int, people: int, prior: int, prior_people: int) -> str:
    if any(type(n) is not int for n in (current, people, prior, prior_people)) or not (
        0 <= people <= current and 0 <= prior_people <= prior
    ):
        raise ValueError("Invalid event totals.")
    volume_change = f"{(current - prior) / prior:+.2%}" if prior else "no baseline"
    people_change = f"{(people - prior_people) / prior_people:+.2%}" if prior_people else "no baseline"
    return f"events {current} vs {prior} ({volume_change}), unique people {people} vs {prior_people} ({people_change})"


def _event_label(name: str) -> str:
    return json.dumps(sanitize_user_text(name, 200, truncate_marker="…", strip_tags=False), ensure_ascii=False)


def _event_counts(subscription: Subscription, access: UserAccessControl, window: ReportWindow) -> tuple[list[str], int]:
    totals = _query(TOTALS, subscription, access, window)
    if len(totals) != 1:
        raise ValueError("Missing event totals.")
    top = _query(TOP_EVENTS, subscription, access, window)
    missing = _query(MISSING_EVENTS, subscription, access, window)
    lines = [
        f"Current [{window.start.isoformat()}, {window.stop.isoformat()}) vs preceding [{window.previous.isoformat()}, {window.start.isoformat()}).",
        "All events, current vs preceding: " + _comparison(*totals[0]),
        f"By current volume (showing {min(ROW_LIMIT, len(top))}, more={len(top) > ROW_LIMIT}):",
    ]
    for name, current, people, prior, prior_people in top[:ROW_LIMIT]:
        lines.append(f"{_event_label(name)}: {_comparison(current, people, prior, prior_people)}")
    lines.append(
        f"Previously active with zero current events (showing {min(ROW_LIMIT, len(missing))}, more={len(missing) > ROW_LIMIT}):"
    )
    for name, count in missing[:ROW_LIMIT]:
        if type(count) is not int or count <= 0:
            raise ValueError("Invalid previous event count.")
        lines.append(f"{_event_label(name)}: 0 vs {count}")
    match = REQUESTED_EVENT.search(sanitize_prompt(subscription.prompt))
    if match:
        name = next(value for value in match.groups() if value is not None)
        if not any(row[0] == name for row in top[:ROW_LIMIT]):
            counts = _query(TOTALS + " AND event = {requested}", subscription, access, window, requested=name)
            if len(counts) != 1:
                raise ValueError("Missing requested event totals.")
            lines.extend(["Requested event, current vs preceding:", f"{_event_label(name)}: {_comparison(*counts[0])}"])
            return lines, 4
    return lines, 3


def _insight_summary(subscription: Subscription, source: ReportInsight) -> str:
    query = source.insight.query or {}
    kind = (query.get("source") or query).get("kind", "Unknown")
    snapshot = build_insight_delivery_snapshot(
        insight=source.insight,
        team=subscription.team,
        dashboard=source.dashboard,
        tile=source.tile,
        user=subscription.created_by,
    )
    results = snapshot.get("query_results")
    if snapshot.get("query_error") or not isinstance(results, dict):
        raise ValueError("An insight could not be queried.")
    rows = results.get("result")
    if not isinstance(rows, list):
        raise ValueError("An insight returned incomplete results.")
    # Generic tables can contain identifying event properties. Never include their raw rows.
    if uses_generic_results_summary(kind):
        summary = f"{len(rows)} rows returned. Row values excluded."
    else:
        summary = build_results_summary(
            kind,
            rows,
            value_format=snapshot.get("value_format"),
            last_period_incomplete=last_period_is_incomplete(kind, results, interval=snapshot.get("interval")),
        )
    title = sanitize_user_text(snapshot.get("name"), 160, none_placeholder="Untitled")
    return f"{title} ({kind}, saved date range): {summary}"


def collect_report_data(
    subscription: Subscription,
    access: UserAccessControl,
    as_of: datetime,
    insights: tuple[ReportInsight, ...],
) -> ReportData:
    window = report_window(subscription, as_of)
    lines, steps = _event_counts(subscription, access, window)
    for source in insights:
        lines.append(_insight_summary(subscription, source))
    evidence = as_untrusted_data("Project event aggregates and selected insight summaries", lines)
    if len(evidence) > 60000:
        raise ValueError("Selected insights exceed the report context size.")
    return ReportData(evidence=evidence, window_end=window.stop.astimezone(UTC), steps=steps + len(insights))

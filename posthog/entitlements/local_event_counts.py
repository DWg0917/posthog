from datetime import datetime

from posthog.clickhouse.client import sync_execute
from posthog.clickhouse.query_tagging import Feature, Product, tags_context
from posthog.clickhouse.workload import Workload
from posthog.constants import AI_EVENT_NAME_PREFIX
from posthog.models.event.new_events_schema import events_read_table, use_new_events_schema
from posthog.tasks.usage_report import BILLABLE_EVENT_EXCLUDED_EVENTS


def count_events(teams: tuple[int, ...], start: datetime, end: datetime) -> list[tuple[int, int]]:
    table = events_read_table(use_new_events_schema(None))
    with tags_context(product=Product.PRODUCT_ANALYTICS, feature=Feature.USAGE_REPORT):
        return sync_execute(
            f"""
            SELECT team_id, uniqExact(uuid)
            FROM {table}
            WHERE team_id IN %(teams)s AND timestamp >= %(start)s AND timestamp < %(end)s
              AND event NOT IN %(excluded)s AND NOT startsWith(event, %(prefix)s)
            GROUP BY team_id
            """,
            {
                "teams": teams,
                "start": start,
                "end": end,
                "excluded": BILLABLE_EVENT_EXCLUDED_EVENTS,
                "prefix": AI_EVENT_NAME_PREFIX,
            },
            workload=Workload.OFFLINE,
        )

from dataclasses import asdict

from django.conf import settings

from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
)

from posthog.cloud_utils import uses_local_access
from posthog.temporal.common.schedule import a_create_schedule, a_schedule_exists, a_update_schedule

from products.subscriptions.backend.temporal.types import ScheduleAllSubscriptionsWorkflowInputs

SUBSCRIPTION_SCHEDULE_ID = "schedule-all-subscriptions-schedule"


async def create_schedule_all_subscriptions_schedule(client: Client) -> None:
    """Register two delivery scans per hour, with no early dispatch on self-managed installations."""
    local = uses_local_access()
    inputs = (
        ScheduleAllSubscriptionsWorkflowInputs(buffer_minutes=0) if local else ScheduleAllSubscriptionsWorkflowInputs()
    )
    schedule_all_subscriptions_schedule = Schedule(
        action=ScheduleActionStartWorkflow(
            "schedule-all-subscriptions",
            asdict(inputs),
            id=SUBSCRIPTION_SCHEDULE_ID,
            task_queue=settings.ANALYTICS_PLATFORM_TASK_QUEUE,
        ),
        spec=ScheduleSpec(cron_expressions=["0,30 * * * *" if local else "25,55 * * * *"]),
        # ALLOW_ALL: if a previous run is still executing, start the new one anyway.
        # Deterministic subscription child IDs prevent duplicate starts while a child is open.
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.ALLOW_ALL),
    )

    if await a_schedule_exists(client, SUBSCRIPTION_SCHEDULE_ID):
        await a_update_schedule(
            client, SUBSCRIPTION_SCHEDULE_ID, schedule_all_subscriptions_schedule, keep_paused=local
        )
    else:
        await a_create_schedule(
            client,
            SUBSCRIPTION_SCHEDULE_ID,
            schedule_all_subscriptions_schedule,
            trigger_immediately=False,
        )

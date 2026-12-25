import asyncio
from datetime import UTC, timedelta
from itertools import pairwise

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError, CommandParser
from django.utils import timezone

from temporalio.client import ScheduleActionStartWorkflow
from temporalio.service import RPCError, RPCStatusCode

from posthog.cloud_utils import uses_local_access
from posthog.temporal.common.client import async_connect

from products.subscriptions.backend.facade.temporal import (
    SUBSCRIPTION_SCHEDULE_ID,
    create_schedule_all_subscriptions_schedule,
)


async def check_schedule(*, apply: bool) -> str:
    async with asyncio.timeout(75):
        client = await async_connect()
        if apply:
            await create_schedule_all_subscriptions_schedule(client)
        info = await client.get_schedule_handle(SUBSCRIPTION_SCHEDULE_ID).describe()

    action = info.schedule.action
    if not isinstance(action, ScheduleActionStartWorkflow) or action.workflow != "schedule-all-subscriptions":
        raise CommandError("The subscription schedule points to an unexpected workflow.")
    if action.task_queue != settings.ANALYTICS_PLATFORM_TASK_QUEUE:
        raise CommandError("The subscription schedule points to a different task queue.")
    if len(action.args) != 1:
        raise CommandError("Expected one delivery schedule argument.")
    args = await client.data_converter.decode(list(action.args))
    if len(args) != 1 or not isinstance(args[0], dict) or args[0].get("buffer_minutes") != 0:
        raise CommandError("The local subscription schedule must select only deliveries already due.")
    if info.schedule.state.paused:
        if apply:
            return "Updated the subscription schedule. It remains paused."
        raise CommandError("The subscription schedule is paused.")
    now = timezone.now()
    upcoming = [run.astimezone(UTC) for run in info.info.next_action_times if run > now]
    if (
        len(upcoming) < 2
        or upcoming[0] - now > timedelta(minutes=30)
        or any(run.minute not in (0, 30) or run.second or run.microsecond for run in upcoming)
        or any(after - before != timedelta(minutes=30) for before, after in pairwise(upcoming))
    ):
        raise CommandError("Expected subscription scans on the hour and half hour.")
    return f"Subscription schedule ready on {action.task_queue}. Next run at {upcoming[0].isoformat()}."


class Command(BaseCommand):
    help = "Check the local subscription schedule or register it on the Django task queue."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--apply", action="store_true", help="Create or update the schedule without triggering it.")

    def handle(self, *args, **options) -> str:
        if not uses_local_access():
            raise CommandError("This command requires a self-managed installation with local access.")
        try:
            return asyncio.run(check_schedule(apply=options["apply"]))
        except TimeoutError:
            raise CommandError("Timed out contacting Temporal for the subscription schedule.") from None
        except RPCError as error:
            if error.status == RPCStatusCode.NOT_FOUND:
                raise CommandError("The subscription schedule is missing. Register it with --apply.") from None
            raise CommandError(f"Temporal could not verify the subscription schedule ({error.status.name}).") from None

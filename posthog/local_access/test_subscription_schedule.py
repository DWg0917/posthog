from datetime import UTC, datetime
from types import SimpleNamespace

from unittest.mock import AsyncMock, Mock, patch

from django.core.management.base import CommandError
from django.test import SimpleTestCase, override_settings

from temporalio.api.common.v1 import Payload
from temporalio.client import ScheduleActionStartWorkflow

from posthog.management.commands.local_subscription_schedule import Command, check_schedule

from products.subscriptions.backend.facade.temporal import SUBSCRIPTION_SCHEDULE_ID

COMMAND = "posthog.management.commands.local_subscription_schedule"
SCHEDULE = "products.subscriptions.backend.temporal.schedule"


@override_settings(
    SELF_MANAGED_LOCAL_FEATURES=True,
    CLOUD_DEPLOYMENT=None,
    EE_AVAILABLE=False,
    ANALYTICS_PLATFORM_TASK_QUEUE="private-queue",
)
class LocalSubscriptionScheduleTest(SimpleTestCase):
    def setUp(self):
        super().setUp()
        clock = patch(f"{COMMAND}.timezone.now", return_value=datetime(2026, 1, 1, 10, 10, tzinfo=UTC))
        clock.start()
        self.addCleanup(clock.stop)
        self.client = Mock()
        self.client.data_converter.decode = AsyncMock(return_value=[{"buffer_minutes": 0}])
        self.action = ScheduleActionStartWorkflow(
            "schedule-all-subscriptions", Payload(), id=SUBSCRIPTION_SCHEDULE_ID, task_queue="private-queue"
        )
        self.schedule = SimpleNamespace(action=self.action, state=SimpleNamespace(paused=False))
        self.info = SimpleNamespace(
            next_action_times=[datetime(2026, 1, 1, 10, 30, tzinfo=UTC), datetime(2026, 1, 1, 11, tzinfo=UTC)]
        )
        self.handle = self.client.get_schedule_handle.return_value
        self.handle.describe = AsyncMock(return_value=SimpleNamespace(schedule=self.schedule, info=self.info))
        connect = patch(f"{COMMAND}.async_connect", new_callable=AsyncMock, return_value=self.client)
        connect.start()
        self.addCleanup(connect.stop)

    async def test_read_only_verification_never_creates_updates_or_triggers_a_delivery(self):
        status = await check_schedule(apply=False)
        self.assertIn("private-queue", status)
        self.assertIn("10:30", status)
        self.client.get_schedule_handle.assert_called_once_with(SUBSCRIPTION_SCHEDULE_ID)
        self.handle.describe.assert_awaited_once()
        self.handle.update.assert_not_called()
        self.handle.trigger.assert_not_called()
        self.client.create_schedule.assert_not_called()

    async def test_updated_schedule_can_describe_a_past_scan_before_the_next_live_slot(self):
        self.info.next_action_times.insert(0, datetime(2026, 1, 1, 10, 0, tzinfo=UTC))
        self.assertIn("10:30", await check_schedule(apply=False))
        self.info.next_action_times = [datetime(2026, 1, 1, 11, minute, tzinfo=UTC) for minute in (0, 30)]
        with self.assertRaisesRegex(CommandError, "half hour"):
            await check_schedule(apply=False)

    async def test_missing_schedule_is_installed_without_an_immediate_run(self):
        self.client.create_schedule = AsyncMock()
        with patch(f"{SCHEDULE}.a_schedule_exists", return_value=False):
            await check_schedule(apply=True)
        request = self.client.create_schedule.await_args.kwargs
        self.assertEqual(request["id"], SUBSCRIPTION_SCHEDULE_ID)
        self.assertFalse(request["trigger_immediately"])
        self.assertEqual(request["schedule"].action.task_queue, "private-queue")
        self.assertEqual(request["schedule"].spec.cron_expressions, ["0,30 * * * *"])
        self.assertEqual(request["schedule"].action.args, [{"buffer_minutes": 0}])
        self.handle.describe.assert_awaited_once()

    async def test_reconciliation_preserves_operator_pause_and_check_reports_it(self):
        self.schedule.state.paused = True
        self.schedule.state.note = "maintenance"
        self.handle.update = AsyncMock()
        status = await check_schedule(apply=True)
        self.assertIn("paused", status)
        updater = self.handle.update.await_args.kwargs["updater"]
        update = await updater(SimpleNamespace(description=self.handle.describe.return_value))
        self.assertTrue(update.schedule.state.paused)
        self.assertEqual(update.schedule.state.note, "maintenance")
        with self.assertRaisesRegex(CommandError, "paused"):
            await check_schedule(apply=False)
        self.client.create_schedule.assert_not_called()
        self.handle.trigger.assert_not_called()

    async def test_misrouted_or_unscheduled_deliveries_fail_verification(self):
        for field, value in [("task_queue", "unused-queue"), ("workflow", "other-workflow")]:
            with self.subTest(field=field), patch.object(self.action, field, value), self.assertRaises(CommandError):
                await check_schedule(apply=False)
        for times in [
            [],
            [datetime(2026, 1, 1, 10, 0, tzinfo=UTC)],
            [datetime(2026, 1, 1, 10, 25, tzinfo=UTC), datetime(2026, 1, 1, 10, 55, tzinfo=UTC)],
            [datetime(2026, 1, 1, 10, 0, tzinfo=UTC), datetime(2026, 1, 1, 11, 0, tzinfo=UTC)],
        ]:
            self.info.next_action_times = times
            with self.subTest(times=times), self.assertRaises(CommandError):
                await check_schedule(apply=False)

    async def test_read_only_check_rejects_the_previous_early_delivery_window(self):
        for payload in [[], [{}], [{"buffer_minutes": 15}], [{"buffer_minutes": -1}], ["invalid"]]:
            self.client.data_converter.decode.return_value = payload
            with self.subTest(payload=payload), self.assertRaisesRegex(CommandError, "already due"):
                await check_schedule(apply=False)
        self.handle.update.assert_not_called()

    @override_settings(SELF_MANAGED_LOCAL_FEATURES=False)
    async def test_upstream_schedule_keeps_its_existing_delivery_window(self):
        from products.subscriptions.backend.facade.temporal import create_schedule_all_subscriptions_schedule

        self.client.create_schedule = AsyncMock()
        with patch(f"{SCHEDULE}.a_schedule_exists", return_value=False):
            await create_schedule_all_subscriptions_schedule(self.client)
        schedule = self.client.create_schedule.await_args.kwargs["schedule"]
        self.assertEqual(schedule.spec.cron_expressions, ["25,55 * * * *"])
        self.assertEqual(schedule.action.args, [{"buffer_minutes": 15}])

    @override_settings(SELF_MANAGED_LOCAL_FEATURES=False)
    def test_plain_installation_cannot_enable_this_schedule(self):
        with self.assertRaises(CommandError):
            Command().handle(apply=True)

from unittest.mock import MagicMock, patch

from django.core.exceptions import ImproperlyConfigured
from django.test import SimpleTestCase, override_settings

from celery.schedules import crontab
from parameterized import parameterized

from posthog.tasks.scheduled import setup_periodic_tasks

from products.workflows.backend.facade.contracts import ProcessedSchedules
from products.workflows.backend.tasks.hog_flows import (
    dispatch_local_workflow_schedules,
    local_workflow_scheduling_enabled,
)


@override_settings(
    CLOUD_DEPLOYMENT=None,
    SELF_MANAGED_LOCAL_FEATURES=True,
    EE_AVAILABLE=False,
    SELF_MANAGED_WORKFLOW_SCHEDULER=True,
    WORKFLOWS_CANCEL_JWT_SECRETS=["test-schedule-key"],
)
class TestLocalWorkflowSchedules(SimpleTestCase):
    def test_periodic_task_dispatches_due_schedules_once_and_expires_before_the_next_tick(self) -> None:
        sender = MagicMock()
        setup_periodic_tasks(sender)
        runs = [
            call
            for call in sender.add_periodic_task.call_args_list
            if call.kwargs.get("name") == "self-managed workflow schedules"
        ]
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0].args[0], crontab(minute="*"))
        self.assertEqual(runs[0].kwargs["expires"], 55)
        result = ProcessedSchedules(processed=["scheduled"], initialized=["new"], failed=[])
        with patch(
            "products.workflows.backend.services.hog_flow_schedules.process_due_schedules", return_value=result
        ) as process:
            runs[0].args[1].apply(throw=True)
        process.assert_called_once_with()

    @parameterized.expand(
        [
            ("disabled", {"SELF_MANAGED_WORKFLOW_SCHEDULER": False}),
            ("community", {"SELF_MANAGED_LOCAL_FEATURES": False}),
            ("enterprise", {"EE_AVAILABLE": True}),
            ("cloud", {"CLOUD_DEPLOYMENT": "US"}),
        ]
    )
    def test_other_deployments_ignore_periodic_and_previously_queued_ticks(self, _name: str, changes: dict) -> None:
        with (
            self.settings(**changes),
            patch("products.workflows.backend.services.hog_flow_schedules.process_due_schedules") as process,
        ):
            self.assertFalse(local_workflow_scheduling_enabled())
            dispatch_local_workflow_schedules.run()
        process.assert_not_called()

    @override_settings(WORKFLOWS_CANCEL_JWT_SECRETS=[])
    def test_misconfigured_worker_cannot_claim_schedules(self) -> None:
        with patch("products.workflows.backend.services.hog_flow_schedules.process_due_schedules") as process:
            with self.assertRaises(ImproperlyConfigured):
                dispatch_local_workflow_schedules.run()
        process.assert_not_called()

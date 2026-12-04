from unittest.mock import patch

from django.test import TestCase

from posthog.celery import app
from posthog.tasks.scheduled import setup_periodic_tasks


class TestScheduledTasks(TestCase):
    def test_usage_report_tasks_are_not_scheduled(self) -> None:
        with patch.object(app, "add_periodic_task", wraps=app.add_periodic_task) as add_periodic_task:
            setup_periodic_tasks(app)

        registered_names = {call.kwargs.get("name") for call in add_periodic_task.call_args_list}
        assert "send instance usage report" not in registered_names
        assert "send delayed org usage reports" not in registered_names

    def test_scheduled_tasks(self) -> None:
        """
        `setup_periodic_tasks` may fail silently. This test ensures that it doesn't.
        """
        try:
            setup_periodic_tasks(app)
        except Exception as exc:
            assert exc is None, exc

"""Temporal wiring re-exports: the only path core may use to register this product's workflows,
activities and schedule.

Kept apart from ``facade/api.py`` so ``temporalio`` stays off the light data-surface import path.
"""

from django.conf import settings

from posthog.cloud_utils import uses_local_access
from posthog.temporal.common.registration import QueueBinding, TemporalRegistration

from products.subscriptions.backend.temporal import ACTIVITIES, WORKFLOWS
from products.subscriptions.backend.temporal.schedule import (
    SUBSCRIPTION_SCHEDULE_ID,
    create_schedule_all_subscriptions_schedule,
)

__all__ = [
    "ACTIVITIES",
    "SUBSCRIPTION_SCHEDULE_ID",
    "WORKFLOWS",
    "create_schedule_all_subscriptions_schedule",
]

TEMPORAL = TemporalRegistration(
    queues=(
        QueueBinding(
            queue_setting="ANALYTICS_PLATFORM_TASK_QUEUE", workflows=tuple(WORKFLOWS), activities=tuple(ACTIVITIES)
        ),
    ),
    schedules=(create_schedule_all_subscriptions_schedule,) if settings.EE_AVAILABLE or uses_local_access() else (),
)

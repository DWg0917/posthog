from __future__ import annotations

import json
import hashlib
from uuid import UUID

from temporalio.exceptions import ApplicationError

from posthog.dataclasses import frozen
from posthog.platform_admin.runtime import can_use_ai, subscription_access
from posthog.query_creator_access import CreatorLeftOrganizationError, assert_creator_can_run

from products.access_control.backend.facade.user_access_control import UserAccessControl, UserAccessControlError
from products.dashboards.backend.facade import api as dashboards_api
from products.subscriptions.backend.facade.contracts import PromptRejectedError
from products.subscriptions.backend.logic.report_prompts import (
    LOCAL_REPORT_STATE,
    local_report_revision,
    local_reports_configured,
    sanitize_prompt,
)
from products.subscriptions.backend.logic.subscription_utils import MAX_INSIGHTS
from products.subscriptions.backend.models.subscription import Subscription, SubscriptionDelivery
from products.subscriptions.backend.models.subscription_context import SubscriptionContext
from products.subscriptions.backend.temporal.insight_snapshot import insight_tiles_in_layout_order
from products.subscriptions.backend.temporal.local_report_data import ReportInsight
from products.subscriptions.backend.temporal.types import AI_REPORT_SNAPSHOT_KEY


@frozen
class AuthorizedReport:
    delivery: SubscriptionDelivery
    prompt: str
    access: UserAccessControl
    insights: tuple[ReportInsight, ...]
    context_revision: str

    @property
    def markdown(self) -> str | None:
        report = self.delivery.content_snapshot.get(AI_REPORT_SNAPSHOT_KEY)
        return report if isinstance(report, str) and report.strip() else None


def _reject() -> ApplicationError:
    return ApplicationError("Report configuration or access changed. Check this subscription.", non_retryable=True)


def _authorized_insights(delivery: SubscriptionDelivery) -> tuple[ReportInsight, ...]:
    subscription = delivery.subscription
    team = subscription.team
    contexts = list(
        SubscriptionContext.objects.for_team(team.id)
        .filter(subscription=subscription)
        .select_related("dashboard", "insight")
        .order_by("created_at", "pk")
    )
    if sorted(ctx.ref for ctx in contexts) != sorted(delivery.context_refs):
        raise _reject()
    sources: list[ReportInsight] = []
    for context in contexts:
        if not context.has_live_target_for_team(team.id):
            raise _reject()
        if context.insight is not None:
            sources.append(ReportInsight(insight=context.insight))
        elif context.dashboard_id is not None:
            dashboard = dashboards_api.get_dashboard(team_id=team.id, dashboard_id=context.dashboard_id)
            if dashboard is None:
                raise _reject()
            assert_creator_can_run(subscription.created_by, team, dashboard.access_ref)
            pairs = insight_tiles_in_layout_order(team_id=team.id, dashboard_id=dashboard.id)
            if not pairs:
                raise _reject()
            for tile, insight in pairs:
                if insight.deleted or insight.team_id != team.id:
                    raise _reject()
                sources.append(ReportInsight(insight=insight, dashboard=dashboard, tile=tile))
    if len(sources) > MAX_INSIGHTS:
        raise ApplicationError(f"Select up to {MAX_INSIGHTS} insights per report.", non_retryable=True)
    if sources:
        assert_creator_can_run(subscription.created_by, team, *(source.insight for source in sources))
    return tuple(sources)


def authorized_report(subscription_id: int, delivery_id: UUID, *, lock: bool = False) -> AuthorizedReport:
    if not local_reports_configured():
        raise ApplicationError("Configure an AI provider to run reports.", non_retryable=True)
    rows = SubscriptionDelivery.objects.select_related("subscription__team__organization", "subscription__created_by")
    if lock:
        rows = rows.select_for_update(of=("self", "subscription"))
    try:
        delivery = rows.get(
            pk=delivery_id, subscription_id=subscription_id, status=SubscriptionDelivery.Status.STARTING
        )
    except SubscriptionDelivery.DoesNotExist:
        raise _reject() from None
    subscription = delivery.subscription
    user = subscription.created_by
    state = delivery.content_snapshot.get(LOCAL_REPORT_STATE)
    if (
        not isinstance(state, dict)
        or subscription.team_id != delivery.team_id
        or subscription.deleted
        or not subscription.enabled
        or user is None
        or subscription.resource_type != Subscription.ResourceType.AI_PROMPT
        or not can_use_ai(subscription.team.organization)
        or not subscription_access(subscription.team.organization)
        or subscription.target_type != delivery.target_type
        or subscription.recipient_label != delivery.target_value
        or subscription.target_type not in Subscription.SubscriptionTarget.values
        or state.get("revision") != local_report_revision(subscription)
    ):
        raise _reject()
    try:
        prompt = sanitize_prompt(subscription.prompt)
        assert_creator_can_run(user, subscription.team)
        access = UserAccessControl(user=user, team=subscription.team)
        if not access.check_access_level_for_resource("query", "viewer"):
            raise _reject()
        insights = _authorized_insights(delivery)
    except (CreatorLeftOrganizationError, UserAccessControlError, PromptRejectedError):
        raise _reject() from None
    revision = hashlib.sha256(
        json.dumps(
            [
                (source.insight.id, source.insight.query, source.dashboard.id if source.dashboard else None)
                for source in insights
            ],
            sort_keys=True,
            default=str,
        ).encode()
    ).hexdigest()
    if state.get("context_revision", revision) != revision:
        raise _reject()
    return AuthorizedReport(
        delivery=delivery, prompt=prompt, access=access, insights=insights, context_revision=revision
    )

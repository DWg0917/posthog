from datetime import date
from uuid import UUID

from django.core.exceptions import ValidationError
from django.db import transaction
from django.utils import timezone

from posthog.dataclasses import frozen
from posthog.entitlements.local_usage import monthly_charge, monthly_statement
from posthog.models import Organization, Team

from .changes import require_manager
from .models import AuditEntry, Usage
from .runtime import event_rate


@frozen
class Statement:
    organization_id: UUID
    month: date
    rate: int
    usage: Usage

    def export(self) -> dict[str, object]:
        if self.usage.events is None or self.usage.refreshed_at is None:
            raise ValidationError("请先更新该月用量。")
        return {
            "organization_id": str(self.organization_id),
            "month_utc": self.month.strftime("%Y-%m"),
            "refreshed_at": self.usage.refreshed_at.isoformat(),
            "currency": "CNY",
            "estimate_only": True,
            "events": self.usage.events,
            "events_by_team": self.usage.events_by_team,
            "ai_calls": self.usage.ai_calls,
            "price_fen_per_million": self.rate,
            "amount_fen": monthly_charge(self.usage.events, self.rate),
        }


def export_statement(organization: Organization, month: date, user_id: int) -> dict[str, object]:
    with transaction.atomic():
        require_manager(user_id)
        usage = Usage.objects.filter(organization=organization, month=month).first()
        if usage is None:
            raise ValidationError("请先更新该月用量。")
        rate = event_rate(organization.pk, month.strftime("%Y-%m"))
        result = Statement(organization_id=organization.pk, month=month, rate=rate, usage=usage).export()
        AuditEntry.objects.create(
            actor_id=user_id,
            operation="export",
            target=organization.name,
            organization_id=organization.pk,
            reason="导出本地估算账单",
            after={key: value for key, value in result.items() if key != "events_by_team"},
        )
        return result


def refresh_usage(organization: Organization, month: date, *, actor_id: int | None) -> Usage:
    from posthog.entitlements.local_event_counts import count_events

    now = timezone.now()
    period = month.strftime("%Y-%m")
    teams = list(Team.objects.filter(organization=organization).values_list("pk", flat=True))
    statement = monthly_statement(
        organization.pk, teams, period, event_rate(organization.pk, period), count_events, now=now
    )
    events = statement["events"]
    breakdown = statement["events_by_team"]
    if not isinstance(events, int) or not isinstance(breakdown, dict):
        raise ValidationError("事件统计无效。")
    with transaction.atomic():
        if actor_id is not None:
            require_manager(actor_id)
        if not Organization.objects.filter(pk=organization.pk, is_pending_deletion=False).exists():
            raise ValidationError("企业已不可用。")
        usage, _ = Usage.objects.select_for_update().get_or_create(organization=organization, month=month)
        if usage.refreshed_at and usage.refreshed_at >= now:
            return usage
        before = usage.events
        usage.events, usage.events_by_team, usage.refreshed_at = events, breakdown, now
        usage.save(update_fields=["events", "events_by_team", "refreshed_at"])
        AuditEntry.objects.create(
            actor_id=actor_id,
            target=organization.name,
            organization_id=organization.pk,
            operation="refresh",
            reason="重新统计月度事件",
            before={"events": before},
            after={"events": events, "month": period},
        )
        return usage

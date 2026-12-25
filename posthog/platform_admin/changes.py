from datetime import date
from uuid import UUID

from django.core.exceptions import PermissionDenied, ValidationError
from django.db import transaction
from django.utils import timezone

from posthog.dataclasses import frozen
from posthog.models import Organization, OrganizationMembership, User
from posthog.models.project import Project

from .forms import (
    AIForm,
    AlertsForm,
    ChangeForm,
    ConfirmForm,
    ContractForm,
    OrganizationForm,
    PlanForm,
    PriceForm,
    RenewForm,
)
from .models import Account, AlertPolicy, AuditEntry, Operator, Plan, Rate
from .rules import State
from .runtime import policy_for

ACTIONS = {
    "create": "创建企业",
    "enable": "启用企业",
    "disable": "停用企业",
    "plan": "创建套餐",
    "archive": "下架套餐",
    "restore": "恢复套餐",
    "assign": "分配套餐",
    "renew": "续期",
    "cancel": "终止订阅",
    "price": "调整单价",
    "ai": "更新 AI 策略",
    "alerts": "调整告警",
    "refresh": "更新用量",
    "export": "导出账单",
    "operator": "设置运营权限",
}


@frozen
class Change:
    actor_id: int
    operation: str
    reason: str
    request_id: UUID
    revision: int

    def audit(
        self, target: str, before: dict[str, object], after: dict[str, object], organization: Organization | None = None
    ) -> None:
        AuditEntry.objects.create(
            actor_id=self.actor_id,
            operation=self.operation,
            request_id=self.request_id,
            reason=self.reason,
            target=target,
            before=before,
            after=after,
            organization_id=organization.pk if organization else None,
        )

    def check(self, version: int) -> None:
        if self.revision != version:
            raise ValidationError("页面数据已更新。请刷新后再提交。")


def require_manager(user_id: int) -> None:
    if (
        not Operator.objects.select_for_update(of=("self",))
        .filter(user_id=user_id, role=Operator.Role.MANAGE, user__is_active=True)
        .exists()
    ):
        raise PermissionDenied


def _snapshot(account: Account) -> dict[str, object]:
    return {
        "plan": account.plan.name if account.plan else None,
        "start": account.starts_on.isoformat() if account.starts_on else None,
        "end": account.ends_on.isoformat() if account.ends_on else None,
        "cancelled": account.cancelled_at.isoformat() if account.cancelled_at else None,
        "ai_enabled": account.ai_enabled,
        "ai_route": account.ai_route,
        "ai_limit": account.ai_limit,
    }


def _confirm(form: ConfirmForm, name: str) -> None:
    if form.cleaned_data["confirm"] != name:
        raise ValidationError("名称不一致。请复制页面显示的完整名称。")


def _set_price(account: Account, month: date, price: int) -> None:
    if month < timezone.now().date().replace(day=1):
        raise ValidationError("已结束的月份不能调价。")
    Rate.objects.update_or_create(account=account, month=month, defaults={"price_fen_per_million": price})


def _assign(account: Account, form: ContractForm, today: date) -> None:
    plan = Plan.objects.select_for_update().get(pk=form.cleaned_data["plan"].pk)
    if plan.archived:
        raise ValidationError("套餐已下架，请重新选择。")
    start = form.cleaned_data["starts_on"]
    if start < today:
        raise ValidationError("请重新选择生效日。")
    if start > today and policy_for(account, today).state == State.ACTIVE:
        raise ValidationError("当前套餐仍在生效。更换套餐时请选择今天，或在到期后再分配。")
    account.plan = plan
    account.starts_on = start
    account.ends_on = form.cleaned_data["ends_on"]
    account.cancelled_at = None
    if form.cleaned_data["apply_price"]:
        _set_price(account, today.replace(day=1), plan.price_fen_per_million)


def _create_organization(change: Change, form: OrganizationForm) -> Organization:
    data = form.cleaned_data
    owners = list(User.objects.filter(email__iexact=data["owner"], is_active=True).only("id")[:2])
    if len(owners) != 1:
        raise ValidationError("请填写一个已启用且唯一的账号邮箱。")
    if Organization.objects.filter(name__iexact=data["name"]).exists():
        raise ValidationError("企业名称已存在，请换一个名称。")
    organization = Organization.objects.create(
        name=data["name"], is_ai_training_opted_in=False, is_ai_data_processing_approved=False
    )
    _, team = Project.objects.create_with_team(initiating_user=None, organization=organization, name=data["project"])
    OrganizationMembership.objects.create(
        user=owners[0], organization=organization, level=OrganizationMembership.Level.OWNER
    )
    account = Account.objects.create(organization=organization, revision=1)
    _assign(account, form, timezone.now().date())
    account.save()
    after = _snapshot(account)
    after.update(owner_id=owners[0].pk, team_id=team.pk, project=team.name, apply_price=data["apply_price"])
    change.audit(organization.name, {}, after, organization)
    return organization


def _plan_change(change: Change, form: PlanForm | ConfirmForm, target: UUID | None) -> None:
    if isinstance(form, PlanForm):
        data = form.cleaned_data
        if Plan.objects.filter(name__iexact=data["name"]).exists():
            raise ValidationError("套餐名称已存在。可为新版套餐选择新名称。")
        plan = Plan.objects.create(
            name=data["name"],
            features=sorted(set(data["options"])),
            monthly_events=data["monthly_events"],
            monthly_ai_calls=data["monthly_ai_calls"],
            price_fen_per_million=int(data["price"] * 100),
        )
        change.audit(
            plan.name,
            {},
            {
                "id": str(plan.pk),
                "features": plan.features,
                "events": plan.monthly_events,
                "ai_limit": plan.monthly_ai_calls,
                "price_fen": plan.price_fen_per_million,
            },
        )
        return
    plan = Plan.objects.select_for_update().get(pk=target)
    _confirm(form, plan.name)
    change.check(plan.revision)
    archived = change.operation == "archive"
    if plan.archived == archived:
        raise ValidationError("套餐状态已有变化。")
    plan.archived = archived
    plan.revision += 1
    plan.save(update_fields=["archived", "revision"])
    change.audit(plan.name, {"archived": not archived}, {"archived": archived, "id": str(plan.pk)})


def _update_alerts(change: Change, form: AlertsForm) -> None:
    policy, _ = AlertPolicy.objects.select_for_update().get_or_create(pk=1)
    change.check(policy.revision)
    before: dict[str, object] = {"usage_percent": policy.usage_percent, "expiry_days": policy.expiry_days}
    policy.usage_percent = form.cleaned_data["usage_percent"]
    policy.expiry_days = form.cleaned_data["expiry_days"]
    policy.revision += 1
    policy.save()
    change.audit("平台告警", before, {"usage_percent": policy.usage_percent, "expiry_days": policy.expiry_days})


def can_suspend(org: Organization, user_id: int) -> bool:
    return not org.for_internal_metrics and not org.members.filter(pk=user_id).exists()


def _set_active(change: Change, org: Organization, form: ConfirmForm) -> None:
    _confirm(form, org.name)
    active = change.operation == "enable"
    if not active and not can_suspend(org, change.actor_id):
        raise ValidationError("不能停用内部组织或自己所属的企业。")
    if (org.is_active is not False) == active:
        raise ValidationError("企业状态已变化，请刷新后重试。")
    expected = org.is_active
    updated = Organization.objects.filter(pk=org.pk, is_active=expected, is_pending_deletion=False).update(
        is_active=active,
        is_not_active_reason=None if active else "This organization has been suspended by the platform administrator.",
        updated_at=timezone.now(),
    )
    if not updated:
        raise ValidationError("企业状态已变化，请刷新后重试。")
    change.audit(org.name, {"active": expected}, {"active": active}, org)


def _update_account(change: Change, org: Organization, form: ChangeForm) -> None:
    from .runtime import event_rate

    account, _ = Account.objects.select_for_update().get_or_create(organization=org)
    change.check(account.revision)
    today = timezone.now().date()
    data = form.cleaned_data
    before = _snapshot(account)
    if isinstance(form, ConfirmForm) and change.operation in ("enable", "disable"):
        _set_active(change, org, form)
    elif isinstance(form, PriceForm):
        month: date = data["month"]
        old = event_rate(org.pk, month.strftime("%Y-%m"))
        price = int(data["price"] * 100)
        _set_price(account, month, price)
        change.audit(org.name, {"price_fen": old}, {"price_fen": price, "month": month.isoformat()}, org)
    else:
        if isinstance(form, ContractForm):
            if data["apply_price"]:
                before["price_fen"] = event_rate(org.pk, today.strftime("%Y-%m"))
            _assign(account, form, today)
        elif isinstance(form, RenewForm):
            if account.ends_on is None or not account.renewable:
                raise ValidationError("仅可为在售且有到期日的套餐续期。")
            if data["ends_on"] and (data["ends_on"] <= account.ends_on or data["ends_on"] < today):
                raise ValidationError("新的到期日必须晚于原到期日，且不能早于今天。")
            account.ends_on = data["ends_on"]
        elif isinstance(form, ConfirmForm) and change.operation == "cancel":
            _confirm(form, org.name)
            if policy_for(account, today).state not in (State.ACTIVE, State.SCHEDULED):
                raise ValidationError("当前没有可以终止的订阅。")
            account.cancelled_at = timezone.now()
        elif isinstance(form, AIForm):
            account.ai_enabled = data["ai_enabled"]
            account.ai_limit = data["ai_limit"]
            account.ai_route = data["ai_route"]
        else:
            raise ValidationError("未识别的操作。")
        after = _snapshot(account)
        if "price_fen" in before:
            after["price_fen"] = event_rate(org.pk, today.strftime("%Y-%m"))
        change.audit(org.name, before, after, org)
    account.revision += 1
    account.save()


@transaction.atomic
def apply_change(user: User, operation: str, form: ChangeForm, target: UUID | None) -> Organization | None:
    require_manager(user.pk)
    data = form.cleaned_data
    change = Change(
        actor_id=user.pk,
        operation=operation,
        reason=data["reason"],
        request_id=data["request_id"],
        revision=data["revision"],
    )
    if AuditEntry.objects.filter(request_id=change.request_id).exists():
        raise ValidationError("此操作已经处理，请刷新页面。")
    if isinstance(form, OrganizationForm):
        return _create_organization(change, form)
    if isinstance(form, AlertsForm):
        _update_alerts(change, form)
    elif operation in ("plan", "archive", "restore") and isinstance(form, (PlanForm, ConfirmForm)):
        _plan_change(change, form, target)
    else:
        org = Organization.objects.get(pk=target, is_pending_deletion=False)
        _update_account(change, org, form)
        return org
    return None

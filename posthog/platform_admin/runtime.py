from datetime import date
from typing import TYPE_CHECKING
from uuid import UUID

from django.apps import apps
from django.conf import settings
from django.db import transaction
from django.utils import timezone

from posthog.cloud_utils import uses_local_access
from posthog.platform_admin.rules import Policy, resolve_policy, subscription_state

if TYPE_CHECKING:
    from posthog.models.organization import Organization
    from posthog.platform_admin.models import Account


def enabled() -> bool:
    return uses_local_access() and apps.is_installed("posthog.platform_admin")


def policy_for(account: "Account | None", today: date) -> Policy:
    plan = account.plan if account else None
    state = subscription_state(
        today=today,
        assigned=plan is not None,
        starts_on=account.starts_on if account else None,
        ends_on=account.ends_on if account else None,
        cancelled=bool(account and account.cancelled_at),
    )
    return resolve_policy(
        state=state,
        features=plan.features if plan else [],
        event_budget=plan.monthly_events if plan else None,
        plan_ai_limit=plan.monthly_ai_calls if plan else None,
        ai_enabled=account.ai_enabled if account else True,
        ai_limit=account.ai_limit if account else None,
        ai_route=account.ai_route if account else "",
    )


def organization_policy(organization_id: UUID) -> Policy:
    from posthog.platform_admin.models import Account

    account = Account.objects.select_related("plan").filter(organization_id=organization_id).first()
    return policy_for(account, timezone.now().date())


def event_rate(organization_id: UUID, month: str) -> int:
    default = settings.SELF_MANAGED_EVENT_PRICE_FEN_PER_MILLION
    if not enabled():
        return default

    from posthog.platform_admin.models import Rate

    period = date.fromisoformat(month + "-01")
    rate = (
        Rate.objects.filter(account_id=organization_id, month__lte=period)
        .order_by("-month")
        .values_list("price_fen_per_million", flat=True)
        .first()
    )
    return default if rate is None else rate


def ai_routes() -> dict[str, str]:
    default = f"{settings.SELF_MANAGED_AI_PROVIDER} / {settings.SELF_MANAGED_AI_MODEL}"
    available = {"": f"部署默认 · {default}" if settings.SELF_MANAGED_AI_MODEL else "部署默认 · 未配置"}
    for route in settings.SELF_MANAGED_AI_ROUTES:
        provider, model = route.split(":", 1)
        available[route] = f"{provider} / {model}"
    return available


def ai_provider_name(organization_id: UUID | None) -> tuple[str | None, bool]:
    provider = settings.SELF_MANAGED_AI_PROVIDER
    if organization_id and enabled():
        route = organization_policy(organization_id).ai_route
        if route:
            if route not in settings.SELF_MANAGED_AI_ROUTES:
                return None, False
            provider = route.partition(":")[0]
    if provider == "fixture" and settings.SELF_MANAGED_AI_MODEL == "lab-chat-fixture":
        return "本地模拟模型", True
    names = {"deepseek": "DeepSeek", "qwen": "通义千问", "zhipu": "智谱 GLM", "openai": "OpenAI"}
    return names.get(provider, "your configured AI provider"), False


def can_use_ai(organization: "Organization") -> bool:
    if (
        organization.is_active is False
        or organization.is_pending_deletion
        or not organization.is_ai_data_processing_approved
        or organization.is_ai_data_processing_locked
    ):
        return False
    if not enabled() or organization._state.adding:
        return True
    policy = organization_policy(organization.pk)
    return policy.ai_limit != 0 and policy.ai_route in ai_routes()


def subscription_access(organization: "Organization") -> bool:
    if not enabled():
        return True
    return (
        organization.is_active is not False
        and not organization.is_pending_deletion
        and organization.is_feature_available("subscriptions")
    )


def reports_allowed(team_id: int) -> bool:
    if not enabled():
        return True
    from posthog.models import Team

    team = Team.objects.select_related("organization").get(pk=team_id)
    return subscription_access(team.organization)


class AIUnavailable(PermissionError):
    pass


def reserve_ai_call(team_id: int | None, *, report: bool = False) -> str:
    if not enabled():
        return settings.SELF_MANAGED_AI_MODEL
    from posthog.models import Team
    from posthog.platform_admin.models import Account, Usage

    if team_id is None:
        raise AIUnavailable("A project is required for managed AI calls.")
    with transaction.atomic():
        org_id = Team.objects.values_list("organization_id", flat=True).get(pk=team_id)
        account, _ = Account.objects.select_for_update().get_or_create(organization_id=org_id)
        org = account.organization
        today = timezone.now().date()
        policy = policy_for(account, today)
        if (
            org.is_active is False
            or org.is_pending_deletion
            or not org.is_ai_data_processing_approved
            or org.is_ai_data_processing_locked
            or policy.ai_limit == 0
            or policy.ai_route not in ai_routes()
            or (report and not policy.permits("subscriptions"))
        ):
            raise AIUnavailable("AI is disabled for this organization.")
        usage, _ = Usage.objects.select_for_update().get_or_create(organization_id=org_id, month=today.replace(day=1))
        if policy.ai_limit is not None and usage.ai_calls >= policy.ai_limit:
            raise AIUnavailable("The monthly AI call limit has been reached.")
        usage.ai_calls += 1
        usage.save(update_fields=["ai_calls"])
        return f"managed:{policy.ai_route}" if policy.ai_route else settings.SELF_MANAGED_AI_MODEL

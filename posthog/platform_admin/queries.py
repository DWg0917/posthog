from datetime import date, timedelta
from uuid import UUID

from django.conf import settings
from django.core.paginator import Paginator
from django.db.models import Count, OuterRef, Prefetch, Q, QuerySet, Subquery, Sum
from django.db.models.functions import Coalesce
from django.utils import timezone

from posthog.dataclasses import frozen
from posthog.entitlements.local_usage import monthly_charge
from posthog.models import Organization, OrganizationMembership, Team, User
from posthog.models.project import Project

from .changes import ACTIONS
from .models import Account, AlertPolicy, AuditEntry, Plan, Rate, Usage
from .rules import OPTIONS, Policy, State, money
from .runtime import ai_routes, policy_for


@frozen
class Company:
    org: Organization
    account: Account | None
    policy: Policy
    events: int | None
    calls: int
    price: str
    cost: str
    model: str
    warnings: list[str]
    usage: Usage | None

    @property
    def state(self) -> str:
        return self.policy.state.value

    @property
    def features(self) -> list[str]:
        return [label for key, (label, _) in OPTIONS.items() if key in self.policy.options]


def month_value(raw: str) -> date:
    today = timezone.now().date()
    value = date.fromisoformat(raw + "-01") if raw else today.replace(day=1)
    if value.year < 2000 or value > today or raw and value.strftime("%Y-%m") != raw:
        raise ValueError("Invalid UTC month.")
    return value


def _warnings(
    policy: Policy, account: Account | None, usage: Usage | None, limits: AlertPolicy, today: date
) -> list[str]:
    warnings = []
    if (
        account
        and account.ends_on
        and policy.state == State.ACTIVE
        and account.ends_on <= today + timedelta(days=limits.expiry_days)
    ):
        warnings.append(f"{(account.ends_on - today).days} 天后到期" if account.ends_on > today else "今天到期")
    if policy.state == State.EXPIRED:
        warnings.append("订阅已到期")
    if usage and usage.month == today.replace(day=1):
        if (
            policy.event_budget
            and usage.events is not None
            and usage.events * 100 >= policy.event_budget * limits.usage_percent
        ):
            warnings.append("事件量达到预警线")
        if policy.ai_limit and usage.ai_calls * 100 >= policy.ai_limit * limits.usage_percent:
            warnings.append("AI 用量达到预警线")
    return warnings


def organizations(month: date) -> QuerySet[Organization]:
    prices = Rate.objects.filter(account_id=OuterRef("pk"), month__lte=month).order_by("-month")
    members = OrganizationMembership.objects.filter(organization_id=OuterRef("pk")).order_by().values("organization_id")
    projects = Project.objects.filter(organization_id=OuterRef("pk")).order_by().values("organization_id")
    return (
        Organization.objects.select_related("platform_account__plan")
        .prefetch_related(
            Prefetch("platform_usage", queryset=Usage.objects.filter(month=month), to_attr="monthly_usage")
        )
        .annotate(
            member_count=Coalesce(Subquery(members.annotate(n=Count("pk")).values("n")), 0),
            project_count=Coalesce(Subquery(projects.annotate(n=Count("pk")).values("n")), 0),
            current_rate=Subquery(prices.values("price_fen_per_million")[:1]),
        )
        .order_by("-created_at", "id")
    )


def company(org: Organization, limits: AlertPolicy, today: date) -> Company:
    account = getattr(org, "platform_account", None)
    policy = policy_for(account, today)
    totals: list[Usage] = getattr(org, "monthly_usage", [])
    usage = totals[0] if totals else None
    measured = usage.events if usage else None
    rate = getattr(org, "current_rate", None)
    if rate is None:
        rate = settings.SELF_MANAGED_EVENT_PRICE_FEN_PER_MILLION
    return Company(
        org=org,
        account=account,
        policy=policy,
        events=measured,
        calls=usage.ai_calls if usage else 0,
        price=money(rate),
        cost=money(monthly_charge(measured, rate)) if measured is not None else "",
        model=ai_routes().get(policy.ai_route, "模型已下线"),
        warnings=_warnings(policy, account, usage, limits, today),
        usage=usage,
    )


def overview(month: date, today: date, limits: AlertPolicy) -> dict[str, object]:
    live = Account.objects.filter(plan__isnull=False, cancelled_at__isnull=True, starts_on__lte=today).filter(
        Q(ends_on__isnull=True) | Q(ends_on__gte=today)
    )
    usage = Usage.objects.filter(month=month).aggregate(
        total_events=Sum("events"),
        measured=Count("events"),
        ai_calls=Sum("ai_calls", default=0),
    )
    return {
        "organizations": Organization.objects.count(),
        "projects": Project.objects.count(),
        "users": User.objects.filter(is_active=True).count(),
        "subscriptions": live.count(),
        "expiring": live.filter(ends_on__lte=today + timedelta(days=limits.expiry_days)).count(),
        "usage_totals": usage,
        "recent": AuditEntry.objects.order_by("-id")[:5],
    }


def listing(section: str, month: date, query: str, status: str, page: str, limits: AlertPolicy) -> dict[str, object]:
    today = timezone.now().date()
    rows = organizations(month)
    if query:
        match = Q(name__icontains=query) | Q(slug__icontains=query)
        try:
            match |= Q(pk=UUID(query))
        except ValueError:
            pass
        rows = rows.filter(match)
    assigned = Q(platform_account__plan__isnull=False)
    current = assigned & Q(platform_account__cancelled_at__isnull=True)
    states = {
        "disabled": Q(is_active=False),
        "default": ~assigned,
        "active": current
        & Q(platform_account__starts_on__lte=today)
        & (Q(platform_account__ends_on__gte=today) | Q(platform_account__ends_on__isnull=True)),
        "scheduled": current & Q(platform_account__starts_on__gt=today),
        "expiring": current
        & Q(
            platform_account__starts_on__lte=today,
            platform_account__ends_on__range=(today, today + timedelta(days=limits.expiry_days)),
        ),
        "expired": current & Q(platform_account__ends_on__lt=today),
        "cancelled": assigned & Q(platform_account__cancelled_at__isnull=False),
    }
    if status in states:
        rows = rows.filter(states[status])
    chunk = Paginator(rows, 10 if section == "overview" else 25).get_page(page)
    return {"companies": [company(org, limits, today) for org in chunk], "page": chunk}


def details(org: Organization, month: date, limits: AlertPolicy) -> dict[str, object]:
    info = company(org, limits, timezone.now().date())
    counts = info.usage.events_by_team if info.usage and info.events is not None else {}
    projects = Team.objects.filter(organization=org).order_by("id").values("pk", "name", "project_id", "project__name")
    return {
        "company": info,
        "teams": [{**team, "events": counts.get(str(team["pk"]))} for team in projects],
        "rates": Rate.objects.filter(account_id=org.pk).order_by("-month")[:12],
        "history": AuditEntry.objects.filter(organization_id=org.pk).order_by("-id")[:8],
    }


def plan_list(query: str, page: str) -> dict[str, object]:
    plans = (
        Plan.objects.filter(name__icontains=query).annotate(assignments=Count("accounts")).order_by("archived", "name")
    )
    chunk = Paginator(plans, 18).get_page(page)
    return {
        "page": chunk,
        "plans": [
            {
                "item": plan,
                "price": money(plan.price_fen_per_million),
                "options": [v[0] for k, v in OPTIONS.items() if k in plan.features],
            }
            for plan in chunk
        ],
    }


def audit_log(query: str, operation: str, page: str, organization: str) -> dict[str, object]:
    records = AuditEntry.objects.order_by("-id")
    if query:
        records = records.filter(Q(reason__icontains=query) | Q(target__icontains=query))
    if organization:
        records = records.filter(organization_id=UUID(organization))
    if operation in ACTIONS:
        records = records.filter(operation=operation)
    return {"page": Paginator(records, 30).get_page(page), "operations": ACTIONS}

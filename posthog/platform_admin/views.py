from datetime import date
from decimal import Decimal
from typing import cast
from urllib.parse import urlencode
from uuid import UUID

from django.contrib import messages
from django.core.cache import cache
from django.core.exceptions import ObjectDoesNotExist, ValidationError
from django.db import IntegrityError
from django.http import Http404, HttpRequest, HttpResponse, HttpResponseBadRequest, HttpResponseForbidden, JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_GET, require_http_methods, require_POST

import structlog

from posthog.models import Organization, User

from . import forms, queries, system
from .access import platform_view
from .changes import ACTIONS, apply_change, can_suspend
from .models import Account, AlertPolicy, Operator, Plan
from .runtime import event_rate
from .usage import export_statement, refresh_usage

logger = structlog.get_logger(__name__)

SECTIONS = {
    "overview": "平台总览",
    "organizations": "企业管理",
    "plans": "套餐管理",
    "subscriptions": "订阅管理",
    "usage": "用量管理",
    "billing": "费用管理",
    "ai": "AI 管理",
    "system": "系统与告警",
    "audit": "操作审计",
}
FORMS: dict[str, tuple[str, type[forms.ChangeForm]]] = {
    "create": ("organizations", forms.OrganizationForm),
    "enable": ("organizations", forms.ConfirmForm),
    "disable": ("organizations", forms.ConfirmForm),
    "plan": ("plans", forms.PlanForm),
    "archive": ("plans", forms.ConfirmForm),
    "restore": ("plans", forms.ConfirmForm),
    "assign": ("subscriptions", forms.ContractForm),
    "renew": ("subscriptions", forms.RenewForm),
    "cancel": ("subscriptions", forms.ConfirmForm),
    "price": ("billing", forms.PriceForm),
    "ai": ("ai", forms.AIForm),
    "alerts": ("system", forms.AlertsForm),
}
HINTS = {
    "disable": "成员将无法访问此企业。数据仍保留，可由运营人员重新启用。不会停止 SDK 采集。",
    "cancel": "立即收回套餐提供的可选权益并停止后续报告交付。保留项目、历史数据和访问控制。",
    "archive": "下架后无法新分配或续期。已生效的订阅保持不变。",
    "plan": "套餐发布后固定权益和价格。调整时可复制为新套餐，已有订阅不会自动切换。",
    "price": "生效月按新单价整月估算，直到下一次调价。不会扣款或生成发票。",
    "assign": "一次只能分配一个套餐。确认后替换当前订阅。身份、安全和基础访问控制始终保留。",
    "alerts": "预警显示在平台总览和企业列表中。事件继续采集，AI 达到上限后暂停调用。",
}


def _base(section: str, role: str, month: date) -> dict[str, object]:
    return {
        "section": section,
        "title": SECTIONS[section],
        "sections": SECTIONS,
        "actions": ACTIONS,
        "today": timezone.now().date(),
        "month": month.strftime("%Y-%m"),
        "can_manage": role == Operator.Role.MANAGE,
    }


@platform_view
@require_GET
def index(request: HttpRequest, role: str, section: str = "overview") -> HttpResponse:
    if section not in SECTIONS:
        raise Http404
    limits = AlertPolicy.objects.filter(pk=1).first() or AlertPolicy()
    query = request.GET.get("q", "").strip()[:100]
    page = request.GET.get("page", "1")
    status = request.GET.get("status", "")
    try:
        month = queries.month_value(request.GET.get("month", ""))
    except ValueError:
        return HttpResponseBadRequest("请选择当前或已结束的 UTC 月份。")
    context = _base(section, role, month)
    params = request.GET.copy()
    params.pop("page", None)
    context.update(q=query, status=status, querystring=params.urlencode(), limits=limits)
    if section == "plans":
        context.update(queries.plan_list(query, page))
    elif section == "audit":
        try:
            context.update(queries.audit_log(query, status, page, request.GET.get("org", "")))
        except ValueError:
            return HttpResponseBadRequest("企业编号无效。")
    elif section == "system":
        context.update(system.services())
    else:
        context.update(queries.listing(section, month, query, status, page, limits))
        if section == "overview":
            context.update(queries.overview(month, timezone.now().date(), limits))
    return render(request, "platform_admin/index.html", context)


@platform_view
@require_GET
def details(request: HttpRequest, role: str, organization_id: UUID) -> HttpResponse:
    try:
        month = queries.month_value(request.GET.get("month", ""))
    except ValueError:
        return HttpResponseBadRequest("月份无效。")
    limits = AlertPolicy.objects.filter(pk=1).first() or AlertPolicy()
    org = get_object_or_404(queries.organizations(month), pk=organization_id)
    context = _base("organizations", role, month)
    context.update(
        queries.details(org, month, limits),
        title=org.name,
        can_suspend=role == Operator.Role.MANAGE and can_suspend(org, cast(User, request.user).pk),
    )
    return render(request, "platform_admin/details.html", context)


def _initial(operation: str, target: UUID | None, clone: str) -> tuple[dict[str, object], str]:
    today = timezone.now().date()
    initial: dict[str, object] = {"starts_on": today, "month": today.strftime("%Y-%m")}
    if operation in ("create", "plan", "alerts"):
        if target is not None:
            raise Http404
        if operation == "alerts":
            policy = AlertPolicy.objects.filter(pk=1).first() or AlertPolicy()
            initial.update(revision=policy.revision, usage_percent=policy.usage_percent, expiry_days=policy.expiry_days)
        elif operation == "plan" and clone:
            try:
                source = get_object_or_404(Plan, pk=UUID(clone))
            except ValueError as error:
                raise Http404 from error
            initial.update(
                options=source.features,
                monthly_events=source.monthly_events,
                monthly_ai_calls=source.monthly_ai_calls,
                price=Decimal(source.price_fen_per_million) / 100,
            )
        return initial, ""
    if target is None:
        raise Http404
    if operation in ("archive", "restore"):
        plan = get_object_or_404(Plan, pk=target)
        return {"revision": plan.revision}, plan.name
    org = get_object_or_404(Organization, pk=target, is_pending_deletion=False)
    account = Account.objects.filter(organization=org).first() or Account(organization=org)
    initial.update(
        revision=account.revision, ai_route=account.ai_route, ai_enabled=account.ai_enabled, ai_limit=account.ai_limit
    )
    if operation == "renew":
        initial["previous_end"] = account.ends_on
    if operation == "price":
        initial["price"] = Decimal(event_rate(org.pk, today.strftime("%Y-%m"))) / 100
    return initial, org.name


@platform_view
@require_http_methods(["GET", "POST"])
def change(request: HttpRequest, role: str, operation: str, target: UUID | None = None) -> HttpResponse:
    if role != Operator.Role.MANAGE:
        return HttpResponseForbidden("只读账号无法更改平台设置。")
    if operation not in FORMS:
        raise Http404
    section, form_type = FORMS[operation]
    initial, name = _initial(operation, target, request.GET.get("copy", ""))
    form = form_type(request.POST if request.method == "POST" else None, initial=initial)
    order = [
        "name",
        "owner",
        "project",
        "plan",
        "starts_on",
        "ends_on",
        "options",
        "monthly_events",
        "monthly_ai_calls",
        "price",
    ]
    form.order_fields([*order, *(key for key in form.fields if key not in order and key != "reason"), "reason"])
    if form.is_valid():
        try:
            org = apply_change(cast(User, request.user), operation, form, target)
        except ValidationError as error:
            form.add_error(None, error)
        except (IntegrityError, ObjectDoesNotExist):
            form.add_error(None, "数据已变更或操作重复，请刷新页面核对。")
        else:
            messages.success(request, f"{ACTIONS[operation]}已完成。")
            if org:
                return redirect("platform_admin:organization", organization_id=org.pk)
            return redirect("platform_admin:section", section=section)
    context = _base(section, role, timezone.now().date())
    context.update(
        title=ACTIONS[operation],
        form=form,
        operation=operation,
        target_name=name,
        hint=HINTS.get(operation),
        previous_end=initial.get("previous_end"),
        danger=operation in ("archive", "disable", "cancel"),
        confirm=isinstance(form, forms.ConfirmForm),
        return_to=reverse("platform_admin:organization", args=[target])
        if target and section != "plans"
        else reverse("platform_admin:section", args=[section]),
    )
    return render(request, "platform_admin/change.html", context, status=400 if form.is_bound else 200)


@platform_view
@require_POST
def statement(request: HttpRequest, role: str, organization_id: UUID, operation: str) -> HttpResponse:
    org = get_object_or_404(Organization, pk=organization_id, is_pending_deletion=False)
    raw = request.POST.get("month", "")
    try:
        month = queries.month_value(raw)
    except ValueError:
        return HttpResponseBadRequest("月份无效。")
    actor = cast(User, request.user)
    if operation == "export":
        try:
            payload = export_statement(org, month, actor.pk)
        except ValidationError:
            return HttpResponseBadRequest("请先更新该月事件用量。")
        response = JsonResponse(payload)
        response["Content-Disposition"] = f'attachment; filename="statement-{organization_id}-{month:%Y-%m}.json"'
        return response
    if operation != "refresh":
        raise Http404
    if not cache.add(f"platform:usage:{org.pk}:{month}", 1, timeout=15):
        return HttpResponse("正在更新用量，请稍后再试。", status=429)
    try:
        refresh_usage(org, month, actor_id=actor.pk)
    except Exception as error:
        logger.warning("platform_usage_refresh_failed", organization_id=str(org.pk), error_type=type(error).__name__)
        messages.error(request, "未能更新用量。保留上次统计结果，请检查数据服务。")
    else:
        messages.success(request, "已按 UTC 月份更新事件用量。")
    return redirect(
        reverse("platform_admin:organization", args=[org.pk]) + "?" + urlencode({"month": month.strftime("%Y-%m")})
    )

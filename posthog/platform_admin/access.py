from collections.abc import Callable
from functools import wraps
from typing import Concatenate, ParamSpec

from django.contrib.auth import SESSION_KEY
from django.contrib.auth.views import redirect_to_login
from django.http import Http404, HttpRequest, HttpResponse, HttpResponseForbidden
from django.utils import timezone, translation
from django.views.decorators.cache import never_cache
from django.views.decorators.csrf import csrf_protect

from loginas.utils import is_impersonated_session
from rest_framework.exceptions import APIException
from rest_framework.request import Request

from posthog.auth import SessionAuthentication
from posthog.models import User

from .models import Account, Operator
from .runtime import enabled, policy_for

P = ParamSpec("P")


def role_for_session(request: HttpRequest) -> str | None:
    user = request.user
    if (
        not enabled()
        or not isinstance(user, User)
        or not user.is_active
        or user.staff_rights_withheld
        or not hasattr(request, "session")
        or request.session.get(SESSION_KEY) != str(user.pk)
        or request.headers.get("Authorization")
        or is_impersonated_session(request)
    ):
        return None
    try:
        if not SessionAuthentication().authenticate(Request(request)):
            return None
    except APIException:
        return None
    return (
        Operator.objects.filter(user_id=user.pk, role__in=Operator.Role.values).values_list("role", flat=True).first()
    )


def billing_context(request: HttpRequest, organization_id: str) -> dict[str, object]:
    account = Account.objects.select_related("plan").filter(organization_id=organization_id).first()
    policy = policy_for(account, timezone.now().date())
    return {
        "organization_id": organization_id,
        "operator": role_for_session(request) is not None,
        "plan": account.plan.name if account and account.plan else None,
        "state": policy.state.name.lower(),
        "starts_on": account.starts_on.isoformat() if account and account.starts_on else None,
        "ends_on": account.ends_on.isoformat() if account and account.ends_on else None,
    }


def platform_view(
    view: Callable[Concatenate[HttpRequest, str, P], HttpResponse],
) -> Callable[Concatenate[HttpRequest, P], HttpResponse]:
    @never_cache
    @csrf_protect
    @wraps(view)
    def guarded(request: HttpRequest, *args: P.args, **kwargs: P.kwargs) -> HttpResponse:
        if not enabled():
            raise Http404
        if not request.user.is_authenticated:
            return redirect_to_login(request.path, login_url="/login")
        role = role_for_session(request)
        if not role or (request.method != "GET" and role != Operator.Role.MANAGE):
            return HttpResponseForbidden("此页面仅供已获授权的平台运营人员使用。")
        with translation.override("zh-hans"), timezone.override("UTC"):
            return view(request, role, *args, **kwargs)

    return guarded

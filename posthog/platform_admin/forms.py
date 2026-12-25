from datetime import date
from decimal import Decimal
from uuid import uuid4

from django import forms
from django.utils import timezone

from posthog.platform_admin.models import Plan
from posthog.platform_admin.rules import OPTIONS
from posthog.platform_admin.runtime import ai_routes

MAX_COUNT = 10**15
MIN_MONTH = date(2000, 1, 1)


class ChangeForm(forms.Form):
    request_id = forms.UUIDField(initial=uuid4, widget=forms.HiddenInput)
    revision = forms.IntegerField(min_value=0, initial=0, widget=forms.HiddenInput)
    reason = forms.CharField(
        label="操作原因",
        min_length=2,
        max_length=240,
        widget=forms.TextInput(attrs={"placeholder": "填写本次变更的原因，勿输入密钥"}),
    )


class PlanForm(ChangeForm):
    name = forms.CharField(label="套餐名称", max_length=64, help_text="企业管理员会在费用页面看到套餐名称。")
    options = forms.MultipleChoiceField(
        label="功能权益",
        choices=[(k, v[0]) for k, v in OPTIONS.items()],
        widget=forms.CheckboxSelectMultiple,
        required=False,
    )
    monthly_events = forms.IntegerField(
        label="每月事件预警线",
        min_value=1,
        max_value=MAX_COUNT,
        required=False,
        help_text="留空不预警。达到预警线后仍接收事件。",
    )
    monthly_ai_calls = forms.IntegerField(
        label="每月 AI 调用上限",
        min_value=0,
        max_value=MAX_COUNT,
        required=False,
        help_text="留空不限，填 0 关闭调用。",
    )
    price = forms.DecimalField(
        label="每百万事件单价（元）", min_value=Decimal("0"), max_digits=12, decimal_places=2, initial=0
    )


class ContractForm(ChangeForm):
    plan = forms.ModelChoiceField(
        label="套餐", queryset=Plan.objects.filter(archived=False).order_by("name"), empty_label="请选择套餐"
    )
    starts_on = forms.DateField(
        label="生效日（UTC）", widget=forms.DateInput(format="%Y-%m-%d", attrs={"type": "date"})
    )
    ends_on = forms.DateField(
        label="到期日（含当天，UTC）",
        widget=forms.DateInput(format="%Y-%m-%d", attrs={"type": "date"}),
        required=False,
        help_text="留空表示长期有效。",
    )
    apply_price = forms.BooleanField(
        label="本月起采用套餐单价",
        required=False,
        help_text="重算本月估算，单价持续有效，直到再次调价。未来生效的套餐请另行定价。",
    )

    def clean(self) -> dict[str, object]:
        data = super().clean() or {}
        start = data.get("starts_on")
        end = data.get("ends_on")
        today = timezone.now().date()
        if start and start < today:
            self.add_error("starts_on", "生效日不能早于今天。")
        if start and end and start > end:
            self.add_error("ends_on", "到期日不能早于生效日。")
        if start and start != today and data.get("apply_price"):
            self.add_error("apply_price", "未来生效的套餐请在费用管理中选择调价月份。")
        return data


class OrganizationForm(ContractForm):
    name = forms.CharField(label="企业名称", max_length=64)
    owner = forms.EmailField(label="所有者邮箱", help_text="填写已有启用账号的邮箱。不会发送邀请或切换其当前项目。")
    project = forms.CharField(label="首个项目", max_length=64, initial="Default project")


class RenewForm(ChangeForm):
    ends_on = forms.DateField(
        label="延长至（含当天，UTC）",
        widget=forms.DateInput(format="%Y-%m-%d", attrs={"type": "date"}),
        required=False,
        help_text="选择新的到期日，或勾选下方选项改为长期有效。",
    )
    indefinite = forms.BooleanField(label="改为长期有效", required=False)

    def clean(self) -> dict[str, object]:
        values = super().clean() or {}
        if "ends_on" in values and bool(values["ends_on"]) == bool(values.get("indefinite")):
            raise forms.ValidationError("请选择新的到期日或长期有效，两者只能选一个。")
        return values


class ConfirmForm(ChangeForm):
    confirm = forms.CharField(label="输入名称确认", max_length=64)


class PriceForm(ChangeForm):
    month = forms.RegexField(
        label="生效月份（UTC）", regex=r"^[0-9]{4}-(0[1-9]|1[0-2])$", widget=forms.TextInput(attrs={"type": "month"})
    )
    price = forms.DecimalField(label="每百万事件单价（元）", min_value=Decimal("0"), max_digits=12, decimal_places=2)

    def clean_month(self) -> date:
        try:
            month = date.fromisoformat(self.cleaned_data["month"] + "-01")
        except ValueError as error:
            raise forms.ValidationError("月份无效。") from error
        if month < timezone.now().date().replace(day=1):
            raise forms.ValidationError("已结束的月份不能调价。")
        return month


def route_choices() -> list[tuple[str, str]]:
    return list(ai_routes().items())


class AIForm(ChangeForm):
    ai_enabled = forms.BooleanField(label="允许企业使用 AI", required=False)
    ai_route = forms.ChoiceField(
        label="模型",
        choices=route_choices,
        required=False,
        help_text="只允许选择部署时已配置的模型。企业仍需同意 AI 数据处理。",
    )
    ai_limit = forms.IntegerField(
        label="企业每月调用上限",
        min_value=0,
        max_value=MAX_COUNT,
        required=False,
        help_text="留空沿用套餐上限。两者都有值时取较小值。",
    )


class AlertsForm(ChangeForm):
    usage_percent = forms.IntegerField(label="用量预警比例（%）", min_value=1, max_value=100)
    expiry_days = forms.IntegerField(label="提前几天提示到期", min_value=1, max_value=365)

from django import template

from ..changes import ACTIONS
from ..rules import OPTIONS, money

register = template.Library()


@register.filter
def quantity(value: int | None) -> str:
    return "未统计" if value is None else f"{value:,}"


@register.filter
def limit_label(value: int | None) -> str:
    return "不限" if value is None else f"{value:,}"


@register.filter
def yuan(value: int) -> str:
    return money(value)


@register.filter
def action_name(value: str) -> str:
    return ACTIONS.get(value, value)


LABELS = {
    "plan": "套餐",
    "start": "生效",
    "end": "到期",
    "cancelled": "终止时间",
    "ai_enabled": "允许 AI",
    "ai_route": "模型",
    "ai_limit": "AI 上限",
    "price_fen": "单价（分）",
    "month": "月份",
    "events": "事件",
    "archived": "已下架",
    "active": "企业启用",
    "owner_id": "所有者编号",
    "team_id": "环境编号",
    "project": "项目",
    "apply_price": "采用套餐单价",
    "id": "编号",
    "features": "权益",
    "usage_percent": "预警比例",
    "expiry_days": "提前天数",
    "role": "权限",
    "month_utc": "统计月份",
    "ai_calls": "AI 调用",
    "estimate_only": "仅估算",
    "amount_fen": "金额（分）",
    "refreshed_at": "更新时间",
    "price_fen_per_million": "每百万事件单价（分）",
    "currency": "币种",
    "organization_id": "企业编号",
}


@register.filter
def readable(fields: dict[str, object]) -> list[str]:
    labels = []
    for key, value in fields.items():
        if value is None or value == "":
            display = "未设置"
        elif isinstance(value, list):
            display = "、".join(OPTIONS.get(item, (item, set()))[0] for item in value) or "无"
        elif isinstance(value, bool):
            display = "是" if value else "否"
        else:
            display = str(value)
        labels.append(f"{LABELS.get(key, key)} · {display}")
    return labels

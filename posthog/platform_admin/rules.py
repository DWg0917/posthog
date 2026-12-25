from datetime import date
from enum import StrEnum

from posthog.dataclasses import frozen


class State(StrEnum):
    DEFAULT = "未分配"
    SCHEDULED = "待生效"
    ACTIVE = "生效中"
    EXPIRED = "已到期"
    CANCELLED = "已终止"


# Security controls and access to existing data must survive a downgrade.
OPTIONS = {
    "subscriptions": ("报表订阅", {"subscriptions"}),
    "local_ai": ("AI 对话与报告", set[str]()),
    "analytics": (
        "高级分析",
        {"paths_advanced", "correlation_analysis", "behavioral_cohort_filtering", "group_analytics"},
    ),
    "replay": (
        "回放增强",
        {
            "recordings_playlists",
            "recordings_file_export",
            "recordings_performance",
            "session_replay_sampling",
            "replay_recording_duration_minimum",
            "replay_feature_flag_based_recording",
        },
    ),
    "alerts": ("分析告警", {"alerts", "high_frequency_alerts", "real_time_alerts"}),
    "pipelines": ("数据管道", {"data_pipelines"}),
    "surveys": ("问卷增强", {"surveys_styling", "surveys_recurring", "surveys_multiple_questions"}),
    "branding": ("主题与品牌", {"white_labelling", "data_color_themes"}),
}
OPTION_BY_KEY = {key: option for option, (_, keys) in OPTIONS.items() for key in keys}


@frozen
class Policy:
    state: State
    options: frozenset[str]
    event_budget: int | None
    ai_limit: int | None
    ai_route: str

    def permits(self, feature: str) -> bool:
        option = OPTION_BY_KEY.get(feature)
        return option is None or option in self.options


def subscription_state(
    *, today: date, assigned: bool, starts_on: date | None, ends_on: date | None, cancelled: bool
) -> State:
    if not assigned:
        return State.DEFAULT
    if cancelled:
        return State.CANCELLED
    if starts_on is None or starts_on > today:
        return State.SCHEDULED
    if ends_on and ends_on < today:
        return State.EXPIRED
    return State.ACTIVE


def resolve_policy(
    *,
    state: State,
    features: list[str],
    event_budget: int | None,
    plan_ai_limit: int | None,
    ai_enabled: bool,
    ai_limit: int | None,
    ai_route: str,
) -> Policy:
    selected = (
        set(OPTIONS) if state == State.DEFAULT else set(features) & OPTIONS.keys() if state == State.ACTIVE else set()
    )
    if not ai_enabled:
        selected.discard("local_ai")
    limits = [v for v in (ai_limit, plan_ai_limit) if v is not None]
    return Policy(
        state=state,
        options=frozenset(selected),
        event_budget=event_budget if state == State.ACTIVE else None,
        ai_limit=min(limits, default=None) if "local_ai" in selected else 0,
        ai_route=ai_route,
    )


def money(fen: int) -> str:
    return f"{fen // 100:,}.{fen % 100:02d}"

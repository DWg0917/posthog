import json
import hashlib

from django.conf import settings

from posthog.schema import SubscriptionAIPromptMaxLength

from posthog.cloud_utils import uses_local_access
from posthog.llm.gateway_client import resolve_ai_gateway_config
from posthog.security.llm_prompt_sanitization import sanitize_user_text

from products.subscriptions.backend.facade.contracts import PromptRejectedError
from products.subscriptions.backend.models.subscription import AIQueryPlanStatus, Subscription

if settings.EE_AVAILABLE:
    from products.subscriptions.backend.temporal.ai_subscription import spec_generator

PROMPT_MAX_LENGTH = int(SubscriptionAIPromptMaxLength.model_fields["root"].default)


LOCAL_REPORT_STATE = "_local_report"


def local_reports_configured() -> bool:
    return uses_local_access() and bool(settings.SELF_MANAGED_AI_MODEL) and resolve_ai_gateway_config() is not None


def local_report_revision(subscription: Subscription) -> str:
    # Teams destinations share a hostname. Bind the report to the actual recipient without storing a webhook URL.
    config = [
        subscription.team_id,
        subscription.created_by_id,
        subscription.prompt,
        subscription.title,
        subscription.ai_prompt_config,
        subscription.frequency,
        subscription.target_type,
        subscription.target_value,
        subscription.integration_id,
        subscription.delivery_config,
        settings.SELF_MANAGED_AI_MODEL,
        settings.SELF_MANAGED_AI_PROVIDER,
    ]
    return hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()


def sanitize_prompt(raw: str | None) -> str:
    if uses_local_access():
        if not raw or "\x00" in raw or len(raw) > PROMPT_MAX_LENGTH:
            raise PromptRejectedError("Enter a valid report question within the character limit.")
        clean = sanitize_user_text(raw, PROMPT_MAX_LENGTH, preserve_newlines=True)
        if not clean:
            raise PromptRejectedError("Enter a report question.")
        return clean
    if not settings.EE_AVAILABLE:
        raise PromptRejectedError("This deployment has no AI report planner.")

    return spec_generator.sanitize_prompt(raw)


def get_ai_query_plan_status(plan: object | None) -> AIQueryPlanStatus:
    if not settings.EE_AVAILABLE:
        return AIQueryPlanStatus.NOT_FROZEN

    return spec_generator.get_ai_query_plan_status(plan)

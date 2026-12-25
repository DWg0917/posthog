import json
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, Literal, TypeVar

from django.conf import settings

import anthropic
import structlog
import jsonschema
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.runnables import RunnableConfig
from pydantic import BaseModel, ValidationError

from posthog.exceptions_capture import capture_exception
from posthog.llm.gateway_client import build_openai_client
from posthog.models import Team, User

if settings.EE_AVAILABLE:
    from ee.hogai.llm import MaxCallbackHandler, MaxChatAnthropic
    from ee.hogai.utils.feature_flags import is_privacy_mode_enabled
else:
    from posthog.llm.local_context import is_privacy_mode_enabled

logger = structlog.get_logger(__name__)

_TIMEOUT_SECONDS = 120
_MAX_OUTPUT_TOKENS = 16000

Schema = TypeVar("Schema", bound=BaseModel)


def invoke_structured(
    *,
    team: Team,
    user: User,
    model: str,
    effort: Literal["low", "medium", "high"],
    feature: str,
    schema: type[Schema],
    system: str,
    human: str,
    excluded_values: frozenset[str],
    allowed_values: Mapping[str, Sequence[str]] | None = None,
    analytics_client: Any = None,
) -> Schema | None:
    """One Claude call that answers in `schema`, or None when the call fails or the answer does not fit.

    The generation goes to LLM analytics through `analytics_client`, failed calls included, so a bad rollout
    shows up there with the model's input and output.
    """
    properties = {"ai_product": "workflows", "ai_feature": feature, "team_id": team.id}
    if not settings.EE_AVAILABLE:
        if team.organization.is_ai_data_processing_approved is not True or is_privacy_mode_enabled(team):
            return None
        constraints = strict_schema(schema, excluded_values, allowed_values or {})
        try:
            with build_openai_client(
                ai_product="workflows",
                trace_id=str(uuid.uuid4()),
                distinct_id=str(user.distinct_id),
                properties={"team_id": str(team.id), "ai_feature": feature},
                privacy_mode=True,
            ) as client:
                completion = client.with_options(max_retries=0, timeout=_TIMEOUT_SECONDS).chat.completions.create(
                    model="workflow-suggestions",
                    messages=[
                        {
                            "role": "system",
                            "content": system
                            + "\nRespond only with a JSON object matching this schema:\n"
                            + json.dumps(constraints),
                        },
                        {"role": "user", "content": human},
                    ],
                    response_format={"type": "json_object"},
                    max_tokens=_MAX_OUTPUT_TOKENS,
                )
            data = json.loads(completion.choices[0].message.content or "")
            jsonschema.validate(data, constraints)
            return schema.model_validate(data)
        except Exception as error:
            logger.warning(
                "workflows.local_suggestions_failed", team_id=team.id, feature=feature, error=type(error).__name__
            )
            return None

    callbacks: list[BaseCallbackHandler] = []
    if analytics_client is not None:
        callbacks.append(
            MaxCallbackHandler(
                analytics_client,
                distinct_id=user.distinct_id,
                trace_id=f"workflows-{feature}-{uuid.uuid4()}",
                properties=properties,
                privacy_mode=is_privacy_mode_enabled(team),
            )
        )
    try:
        llm = MaxChatAnthropic(
            model=model,
            user=user,
            team=team,
            # PostHog covers these calls, so they do not count toward the customer's AI credits. The gateway still
            # refuses them once the team has used up its credits.
            billable=False,
            inject_context=False,
            streaming=False,
            disable_streaming=True,
            stream_usage=False,
            max_tokens=_MAX_OUTPUT_TOKENS,
            # Current Claude models only think adaptively, and a forced tool call (langchain's structured output)
            # does not work with thinking. The API's own JSON schema output does.
            thinking={"type": "adaptive"},
            model_kwargs={
                "output_config": {
                    "effort": effort,
                    "format": {
                        "type": "json_schema",
                        "schema": strict_schema(schema, excluded_values, allowed_values or {}),
                    },
                }
            },
            default_request_timeout=_TIMEOUT_SECONDS,
            # Retries would outlast the three minutes the frontend polls for, so a failed call fails the run.
            max_retries=0,
            posthog_properties=properties,
        )
        response = llm.invoke([("system", system), ("human", human)], config=RunnableConfig(callbacks=callbacks))
        return schema.model_validate_json(_response_text(response.content))
    except ValidationError as error:
        # The error's input holds model output, which can carry project content, so only types and paths are logged.
        logger.warning(
            "workflows.data_suggestions.llm_malformed",
            team_id=team.id,
            feature=feature,
            errors=[{"type": item["type"], "loc": item["loc"]} for item in error.errors(include_input=False)],
        )
        return None
    except Exception as error:
        logger.warning("workflows.data_suggestions.llm_failed", team_id=team.id, feature=feature, exc_info=True)
        if not _is_gateway_credit_refusal(error):
            capture_exception(error, {"team_id": team.id, "ai_feature": feature})
        return None


def _is_gateway_credit_refusal(error: Exception) -> bool:
    # The gateway marks its own credit refusals with X-PostHog-Denial. A team that is out of credits gets these by
    # design, so they are not errors. A 402 without that header is the provider refusing the gateway's account.
    return (
        isinstance(error, anthropic.APIStatusError)
        and error.status_code == 402
        and bool(error.response.headers.get("X-PostHog-Denial"))
    )


def strict_schema(
    schema: type[BaseModel], excluded_values: frozenset[str], allowed_values: Mapping[str, Sequence[str]]
) -> dict[str, Any]:
    # The API's JSON schema output requires every object to forbid properties the schema does not list.
    # Removing a value from every enum means the model cannot pick a channel the team has not connected.
    # A property in `allowed_values` only accepts those strings, so the model cannot make up an event name. It is
    # restricted after the exclusions, so an event named like a channel stays available.
    def close_objects(node: Any) -> None:
        if isinstance(node, dict):
            if node.get("type") == "object":
                node["additionalProperties"] = False
            if isinstance(node.get("enum"), list):
                node["enum"] = [value for value in node["enum"] if value not in excluded_values]
            for value in node.values():
                close_objects(value)
        elif isinstance(node, list):
            for value in node:
                close_objects(value)

    def restrict(node: Any) -> None:
        if isinstance(node, dict):
            if node.get("type") == "object":
                for name, values in allowed_values.items():
                    if name in node.get("properties", {}):
                        _restrict_strings(node["properties"][name], list(values))
            for value in node.values():
                restrict(value)
        elif isinstance(node, list):
            for value in node:
                restrict(value)

    json_schema = schema.model_json_schema()
    close_objects(json_schema)
    restrict(json_schema)
    return json_schema


def _restrict_strings(property_schema: dict[str, Any], values: list[str]) -> None:
    # A nullable string is `anyOf: [{type: string}, {type: null}]`, so the enum goes on the string branch.
    branches = property_schema.get("anyOf", [property_schema])
    for branch in branches:
        if branch.get("type") == "string":
            branch["enum"] = values


def _response_text(content: str | list[Any]) -> str:
    # With thinking on, the answer is the text blocks after the thinking blocks.
    if isinstance(content, str):
        return content
    return "".join(
        block.get("text", "") for block in content if isinstance(block, dict) and block.get("type") == "text"
    )

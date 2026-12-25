import re
import secrets
from copy import deepcopy
from typing import Any

from tools.self_managed_deploy.compose_config import node_healthcheck
from tools.self_managed_deploy.data_services import attachment_credentials

WORKFLOW_PURPOSES = (
    "workflows_cancel",
    "workflows_reschedule",
    "workflows_step_resume",
    "workflows_transactional_email",
    "cdp_liquid_validate",
    "workflow_add_to_static_cohort",
    "workflow_message_opt_out",
    "workflow_classify",
    "workflow_scout_run",
    "workflow_slack_dm_team_member",
    "workflow_vision_request",
    "conversations_tickets",
    "customer_analytics_accounts",
    "tasks_create",
)
MATCHER = "workflow-subscription-matcher"
MATCHER_GROUPS = tuple(
    "cdp-hogflow-subscription-matcher-" + suffix
    for suffix in (
        "consumer",
        "person-consumer",
        "internal-events-consumer",
        "person-distinct-id-consumer",
        "cohort-membership-consumer",
    )
)


def generate_workflow_keys() -> dict[str, str]:
    return {purpose: secrets.token_hex(48) for purpose in (*WORKFLOW_PURPOSES, "email_links")}


def _signing_environment(endpoints: dict[str, Any]) -> dict[str, str]:
    keys = endpoints["workflow_signing_keys"]
    if not isinstance(keys, dict) or set(keys) != {*WORKFLOW_PURPOSES, "email_links"}:
        raise ValueError("Provide one workflow_signing_keys entry for each supported purpose.")
    used = {v for v in endpoints.values() if isinstance(v, str)}
    result = {}
    for name, value in keys.items():
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{96}(?:,[0-9a-f]{96})?", value):
            raise ValueError("Each workflow signing key needs 48 random bytes encoded as lowercase hex.")
        for key in value.split(","):
            if key in used:
                raise ValueError("Use distinct keys for each workflow signing purpose.")
            used.add(key)
        result["CDP_LINK_SIGNING_KEYS" if name == "email_links" else name.upper() + "_JWT_SECRET"] = value
    return result


def _matcher(plugins: dict[str, Any]) -> dict[str, Any]:
    config = plugins["environment"]
    if not config.get("CYCLOTRON_NODE_DATABASE_URL"):
        raise ValueError("Workflow subscriptions need the plugin Cyclotron database.")
    environment = {
        k: v
        for k, v in config.items()
        if k
        in {
            "NODE_ENV",
            "DATABASE_URL",
            "PERSONS_DATABASE_URL",
            "BEHAVIORAL_COHORTS_DATABASE_URL",
            "CYCLOTRON_NODE_DATABASE_URL",
            "SITE_URL",
            "REDIS_URL",
            "SELF_MANAGED_REDIS_FAILOVER",
            "MMDB_FILE_LOCATION",
            "PERSONHOG_ADDR",
            "PERSONHOG_ENABLED",
            "UV_THREADPOOL_SIZE",
            "CDP_DLQ_ENABLED",
            "CDP_LINK_SIGNING_KEYS",
            "KAFKA_HOSTS",
            "KAFKA_CONSUMER_FETCH_WAIT_MAX_MS",
            "KAFKA_MSK_CDP_INTAKE_PRODUCER_SECURITY_PROTOCOL",
        }
        or k.startswith(("CLICKHOUSE_", "CDP_REDIS_", "CDP_VALKEY_"))
        or (k.startswith("KAFKA_") and k.endswith("_METADATA_BROKER_LIST"))
    }
    environment["PLUGIN_SERVER_MODE"] = "cdp-hogflow-subscription-matcher"
    service = {
        k: deepcopy(plugins[k])
        for k in ("image", "pull_policy", "command", "init", "logging", "volumes", "stop_grace_period")
        if k in plugins
    }
    service["environment"] = environment
    service["restart"] = "unless-stopped"
    service["depends_on"] = {
        name: condition
        for name, condition in plugins.get("depends_on", {}).items()
        if name in {"personhog-router", "postgres-router", "redis-router", "valkey-router", "clickhouse-router"}
    }
    service["healthcheck"] = node_healthcheck()
    return service


def configure_workflows(services: dict[str, Any], endpoints: dict[str, Any]) -> None:
    storage = attachment_credentials(endpoints)
    if "workflow_signing_keys" not in endpoints:
        if storage:
            raise ValueError("Email attachments require workflow signing keys.")
        return
    signing = _signing_environment(endpoints)
    reserved = {
        *signing,
        "SELF_MANAGED_WORKFLOW_SCHEDULER",
        "INTERNAL_API_BASE_URL",
        "CDP_API_URL",
        "HOG_INVOCATION_RESULTS_ENABLED",
        "CDP_EMAIL_ATTACHMENTS_TEAMS",
    }
    for name, overrides in endpoints.get("service_environment_overrides", {}).items():
        if reserved.intersection(overrides) or any(
            key.startswith(("CDP_EMAIL_ATTACHMENTS_S3_", "CDP_EMAIL_ATTACHMENTS_VALKEY_")) for key in overrides
        ):
            raise ValueError(f"Use the shared workflow settings for {name}.")
    if "plugins" not in services:
        raise ValueError("Workflow services require the plugin server.")
    plugins = services["plugins"]
    plugins["environment"]["CDP_LINK_SIGNING_KEYS"] = signing.pop("CDP_LINK_SIGNING_KEYS")
    services[MATCHER] = _matcher(plugins)
    plugins["environment"].update(
        signing, INTERNAL_API_BASE_URL="http://web:8000", HOG_INVOCATION_RESULTS_ENABLED="true"
    )
    if storage:
        env = plugins["environment"]
        if (
            env.get("CDP_VALKEY_HOST") != "valkey-router"
            or not env.get("CDP_VALKEY_PASSWORD")
            or not env.get("CDP_VALKEY_PORT")
        ):
            raise ValueError("Email attachment counters require the local plugin Valkey router.")
        env.update(
            CDP_EMAIL_ATTACHMENTS_TEAMS="*",
            CDP_EMAIL_ATTACHMENTS_VALKEY_HOST=env["CDP_VALKEY_HOST"],
            CDP_EMAIL_ATTACHMENTS_VALKEY_PORT=env["CDP_VALKEY_PORT"],
            CDP_EMAIL_ATTACHMENTS_VALKEY_PASSWORD=env["CDP_VALKEY_PASSWORD"],
            CDP_EMAIL_ATTACHMENTS_VALKEY_TLS="false",
            CDP_EMAIL_ATTACHMENTS_S3_BUCKET="posthog-files",
            CDP_EMAIL_ATTACHMENTS_S3_PREFIX="email-attachments",
            CDP_EMAIL_ATTACHMENTS_S3_REGION=endpoints["object_storage_region"],
            CDP_EMAIL_ATTACHMENTS_S3_ENDPOINT="http://seaweedfs-router:8333",
            CDP_EMAIL_ATTACHMENTS_S3_PUBLIC_ENDPOINT=f"https://{endpoints['domain']}",
            CDP_EMAIL_ATTACHMENTS_S3_ACCESS_KEY_ID=storage["EMAIL_ATTACHMENT_ACCESS_KEY_ID"],
            CDP_EMAIL_ATTACHMENTS_S3_SECRET_ACCESS_KEY=storage["EMAIL_ATTACHMENT_SECRET_ACCESS_KEY"],
        )
        for router in ("seaweedfs-router", "valkey-router"):
            plugins.setdefault("depends_on", {})[router] = {"condition": "service_healthy"}
    for name in ("web", "worker", "temporal-django-worker"):
        if name in services:
            services[name]["environment"].update(signing, CDP_API_URL="http://plugins:6738")
    for name in ("worker", "celery-beat"):
        if name in services:
            services[name]["environment"]["SELF_MANAGED_WORKFLOW_SCHEDULER"] = "true"

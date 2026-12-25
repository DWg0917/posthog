"""Configure private PromQL and LogQL access."""

from pathlib import Path
from typing import Any

from tools.self_managed_deploy.compose_config import application_addresses
from tools.self_managed_deploy.reader import Reader

READER = Reader.SNUFFLE.username


def configure_snuffle(services: dict[str, Any], endpoints: dict[str, Any], build_context: str) -> None:
    password = Reader.SNUFFLE.password(endpoints)
    if password is None:
        return
    application_addresses(endpoints.get("app_addresses"))
    services["snuffle"] = {
        "image": "private-posthog-snuffle:0.136.0",
        "build": {"context": str(Path(build_context).resolve() / "docker/snuffle")},
        "restart": "unless-stopped",
        "pull_policy": "never",
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "depends_on": {"clickhouse-router": {"condition": "service_healthy"}},
        "environment": {
            "CH_ADDR": "clickhouse-router:9000",
            "CH_DATABASE": "posthog",
            "CH_SCHEMA_LAYOUT": "posthog",
            "CH_LOGS_TABLE": "logs_distributed",
            "CH_LOG_ATTRIBUTES_TABLE": "log_attributes_distributed",
            "SNUFFLE_ALLOW_UNAUTHENTICATED": "false",
            "SNUFFLE_SELF_SCRAPE_ENABLED": "false",
        },
    }
    for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
        if name not in services:
            continue
        service = services[name]
        env = service.setdefault("environment", {})
        if any(
            key.startswith(("SNUFFLE_APM_", "SNUFFLE_METRICS_")) and not key.endswith("_TIMEOUT_SECONDS") for key in env
        ):
            raise ValueError("Remove per-service Snuffle endpoints and credentials when using the local reader.")
        for prefix in ("SNUFFLE_APM", "SNUFFLE_METRICS"):
            env[f"{prefix}_URL"] = "http://snuffle:9091"
            env[f"{prefix}_USER"] = READER
            env[f"{prefix}_PASSWORD"] = password
        service.setdefault("depends_on", {})["snuffle"] = {"condition": "service_started"}

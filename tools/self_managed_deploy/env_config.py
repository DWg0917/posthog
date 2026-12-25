import os
import re
import json
import stat
import base64
import secrets
import ipaddress
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.compact import compact_layout
from tools.self_managed_deploy.compose_config import application_addresses
from tools.self_managed_deploy.data_services import SEAWEEDFS_SIGNING_KEYS, clickhouse_shards, render_data_node_compose
from tools.self_managed_deploy.identity import is_hostname
from tools.self_managed_deploy.ingress import trusted_networks
from tools.self_managed_deploy.kraft import apache_kafka, new_identity
from tools.self_managed_deploy.workflows import generate_workflow_keys

AI_PROVIDERS = ("deepseek", "qwen", "zhipu", "openai")
AI_ROUTE = re.compile(rf"(?:{'|'.join(AI_PROVIDERS)}):[A-Za-z0-9_.-]{{1,96}}")


def read_ai_config(path: Path) -> dict[str, str]:
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.getuid():
            raise ValueError("Use a private AI configuration file owned by the current user.")
        if info.st_size > 16384:
            raise ValueError("Expected a small JSON file for the AI provider.")
        config = json.load(source)
    validate_ai_config(config)
    return config


def validate_ai_config(config: dict[str, str]) -> None:
    extra_keys = {f"{provider}_api_key" for provider in AI_PROVIDERS}
    if not isinstance(config, dict) or set(config) - {"thinking", "routes"} - extra_keys != {
        "provider",
        "model",
        "api_key",
    }:
        raise ValueError("Set provider, model and api_key. Check optional AI settings.")
    if config["provider"] not in AI_PROVIDERS:
        raise ValueError("Choose deepseek, qwen, zhipu or openai as the AI provider")
    routes = config.get("routes", "")
    if not isinstance(routes, str):
        raise ValueError("Use a comma-separated list of provider:model pairs.")
    selected = routes.split(",") if "routes" in config else []
    if (
        len(selected) > 32
        or len(selected) != len(set(selected))
        or any(not AI_ROUTE.fullmatch(route) for route in selected)
    ):
        raise ValueError("Use up to 32 distinct provider:model pairs in routes.")
    key_names = {f"{route.split(':')[0]}_api_key" for route in selected if route.split(":")[0] != config["provider"]}
    if set(config) & extra_keys != key_names:
        raise ValueError("Supply one provider-specific API key for each additional provider in routes.")
    for key in ("model", "api_key", *key_names):
        if not isinstance(config.get(key), str) or not re.fullmatch(r"[A-Za-z0-9._:/+=-]{1,512}", config[key]):
            raise ValueError(f"Set a valid AI {key}")
    if config["model"].startswith("managed:"):
        raise ValueError("The managed: prefix is reserved for configured routes.")
    if len({config[key] for key in ("api_key", *key_names)}) != len(key_names) + 1:
        raise ValueError("Use a separate API key for each provider.")
    if "thinking" in config and (config["provider"] == "openai" or "openai_api_key" in key_names):
        raise ValueError("Omit thinking when using OpenAI as the default provider or in routes.")
    if "thinking" in config and config["thinking"] not in ("enabled", "disabled"):
        raise ValueError("Set thinking to enabled or disabled, or omit it to use the model default.")


def cluster_app_addresses(cluster: dict[str, Any]) -> dict[str, str]:
    application = application_addresses(cluster.get("app_addresses"))
    for shard in clickhouse_shards(cluster):
        if any(host["name"] in application or host["address"] in application.values() for host in shard):
            raise ValueError("Keep app names and app_addresses separate from the data hosts.")
    allowed = [ipaddress.ip_network(str(cidr), strict=False) for cidr in cluster.get("client_cidrs", [])]
    if not all(any(ipaddress.ip_address(address) in cidr for cidr in allowed) for address in application.values()):
        raise ValueError("Include both app_addresses in client_cidrs.")
    return application


def write_endpoints(cluster: dict[str, Any], domain: str, output: Path, trusted_proxy_cidrs: list[str]) -> None:
    if not is_hostname(domain):
        raise ValueError("domain must be a hostname")
    layout = compact_layout(cluster)
    raw_nodes = layout.coordination[:1] if layout else cluster.get("nodes")
    if not isinstance(raw_nodes, list) or len(raw_nodes) != (1 if layout else 3):
        raise ValueError("cluster must contain exactly three data nodes")
    addresses: list[str] = []
    for node in raw_nodes:
        if not isinstance(node, dict):
            raise ValueError("cluster nodes must be objects")
        try:
            address = ipaddress.ip_address(str(node.get("address", "")))
        except ValueError as error:
            raise ValueError("data node addresses must be private IPv4 addresses") from error
        if address.version != 4 or not address.is_private or address.is_loopback or address.is_link_local:
            raise ValueError("data node addresses must be private IPv4 addresses")
        addresses.append(str(address))
    if len(set(addresses)) != len(raw_nodes):
        raise ValueError("data node addresses must be unique")
    trusted_proxy_cidrs = trusted_networks(trusted_proxy_cidrs)

    def hosts(port: int) -> str:
        return ",".join(f"{address}:{port}" for address in addresses)

    postgres_password = secrets.token_hex(32)
    redis_password = secrets.token_hex(32)
    flags_redis_password = secrets.token_hex(32)
    endpoints = {
        "postgres_url": f"postgresql://posthog:{postgres_password}@postgres-router:5432/posthog",
        "postgres_hosts": hosts(5433),
        "livestream_authorization_signing_key": secrets.token_hex(48),
        "private_ai_tokens": {name: secrets.token_hex(32) for name in ("app-1", "app-2")},
        "postgres_superuser_password": secrets.token_hex(32),
        "postgres_replication_password": secrets.token_hex(32),
        "clickhouse_hosts": ",".join(
            f"{node['address']}:9000" for group in clickhouse_shards(cluster) for node in group
        ),
        "clickhouse_user": "app",
        "clickhouse_password": secrets.token_hex(32),
        "clickhouse_migrations_password": secrets.token_hex(32),
        "kafka_hosts": hosts(9092),
        "native_json_dual_write": False,
        "shard_logs_and_traces": True,
        "dedicated_cohort_database": True,
        "workflow_signing_keys": generate_workflow_keys(),
        "event_price_fen_per_million": 0,
        "multi_org_enabled": False,
        "redis_url": f"redis://:{redis_password}@redis-router:6379/0",
        "redis_hosts": hosts(6379),
        "flags_redis_url": f"redis://:{flags_redis_password}@flags-redis-router:6380/0",
        "flags_redis_hosts": hosts(6380),
        "valkey_url": f"redis://:{secrets.token_hex(32)}@valkey-router:6381/0",
        "valkey_host": "valkey-router",
        "valkey_port": 6381,
        "valkey_hosts": hosts(6381),
        "seaweedfs_hosts": hosts(8333),
        "seaweedfs_database_password": secrets.token_hex(32),
        "seaweedfs_signing_keys": {key: secrets.token_hex(32) for key in SEAWEEDFS_SIGNING_KEYS},
        "object_storage_access_key_id": secrets.token_hex(20),
        "object_storage_secret_access_key": secrets.token_hex(32),
        "object_storage_region": "us-east-1",
        "object_storage_public_endpoint": f"https://{domain}",
        "session_replay_access_key_id": secrets.token_hex(20),
        "session_replay_secret_access_key": secrets.token_hex(32),
        "temporal_payload_key": secrets.token_hex(32),
        "replay_export_access_key_id": secrets.token_hex(20),
        "replay_export_secret_access_key": secrets.token_hex(32),
        "cohort_checkpoint_access_key_id": secrets.token_hex(20),
        "cohort_checkpoint_secret_access_key": secrets.token_hex(32),
        "email_attachment_access_key_id": secrets.token_hex(20),
        "email_attachment_secret_access_key": secrets.token_hex(32),
        "batch_export_stage_access_key_id": secrets.token_hex(20),
        "batch_export_stage_secret_access_key": secrets.token_hex(32),
        "cymbal_access_key_id": secrets.token_hex(20),
        "cymbal_secret_access_key": secrets.token_hex(32),
        "session_replay_region": "us-east-1",
        "temporal_hosts": hosts(7233),
        "temporal_database_password": secrets.token_hex(32),
        "etcd_endpoints": ",".join(f"http://{address}:2379" for address in addresses),
        "domain": domain,
        "trusted_proxy_cidrs": trusted_proxy_cidrs,
        "service_environment_overrides": {},
    }

    if layout:
        endpoints.update(layout.endpoints)
        endpoints["compact_cluster"] = cluster
        endpoints["capture_v1_retry"] = True
    if apache_kafka(cluster):
        endpoints["kafka_kraft"] = new_identity(cluster)
    if "app_addresses" in cluster:
        endpoints["app_addresses"] = cluster_app_addresses(cluster)
        endpoints["clickhouse_snuffle_password"] = secrets.token_hex(32)
        endpoints["clickhouse_cohorts_password"] = secrets.token_hex(32)
    render_data_node_compose(cluster, str(raw_nodes[0].get("name", "")), endpoints)
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as endpoint_file:
        json.dump(endpoints, endpoint_file, indent=2)
        endpoint_file.write("\n")


def generate_oidc_key() -> str:
    result = subprocess.run(["openssl", "genrsa", "3072"], check=True, capture_output=True, text=True)
    key = result.stdout.strip()
    if not key.startswith(("-----BEGIN PRIVATE KEY-----", "-----BEGIN RSA PRIVATE KEY-----")):
        raise ValueError("OpenSSL did not return a private signing key.")
    return key.replace("\n", "\\n")


def write_app_env(endpoints: dict[str, Any], app_tag: str, output: Path) -> None:
    domain = str(endpoints.get("domain", ""))
    if not re.fullmatch(r"[A-Za-z0-9.-]+", domain) or ".." in domain:
        raise ValueError("domain must be a hostname")
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", app_tag):
        raise ValueError("app_tag must be a valid Docker image tag")

    values = {
        "POSTHOG_SECRET": secrets.token_hex(48),
        "OIDC_RSA_PRIVATE_KEY": generate_oidc_key(),
        "BATCH_EXPORTS_ENABLED": "true",
        "ENCRYPTION_SALT_KEYS": secrets.token_hex(16),
        "CDP_SEALED_STATE_KEYS": base64.b64encode(secrets.token_bytes(24)).decode(),
        "OPT_OUT_CAPTURE": "1",
        "DOMAIN": domain,
        "TLS_BLOCK": "",
        "REGISTRY_URL": "posthog/posthog",
        "CADDY_TLS_BLOCK": "",
        "CADDY_HOST": f'"{domain}, http://, https://"',
        "POSTHOG_APP_TAG": app_tag,
        "OBJECT_STORAGE_REPLAY_ACCESS_KEY_ID": _required_endpoint(endpoints, "session_replay_access_key_id"),
        "OBJECT_STORAGE_REPLAY_SECRET_ACCESS_KEY": _required_endpoint(endpoints, "session_replay_secret_access_key"),
        "OBJECT_STORAGE_CYMBAL_ACCESS_KEY_ID": _required_endpoint(endpoints, "cymbal_access_key_id"),
        "OBJECT_STORAGE_CYMBAL_SECRET_ACCESS_KEY": _required_endpoint(endpoints, "cymbal_secret_access_key"),
        "POSTHOG_NODE_TAG": "latest",
        "SESSION_RECORDING_V2_METADATA_SWITCHOVER": datetime.now(UTC).isoformat(timespec="seconds"),
        "INTERNAL_REQUEST_TOKEN": secrets.token_hex(48),
        "BROWSERLESS_SECRET": secrets.token_hex(48),
        "RECORDING_API_JWT_SECRET": secrets.token_hex(48),
        "OBJECT_STORAGE_ACCESS_KEY_ID": _required_endpoint(endpoints, "object_storage_access_key_id"),
        "OBJECT_STORAGE_SECRET_ACCESS_KEY": _required_endpoint(endpoints, "object_storage_secret_access_key"),
    }
    content = "".join(f"{key}={value}\n" for key, value in values.items())
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as env_file:
        env_file.write(content)


def _required_endpoint(endpoints: dict[str, Any], key: str) -> str:
    value = str(endpoints.get(key, ""))
    if not value or "\n" in value or "\r" in value:
        raise ValueError(f"{key} must be a non-empty single-line value")
    return value

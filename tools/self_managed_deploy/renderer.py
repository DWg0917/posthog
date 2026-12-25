import re
import secrets
import ipaddress
from copy import deepcopy
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from tools.self_managed_deploy.analytics_scaling import configure_analytics_dns
from tools.self_managed_deploy.compact import endpoint_layout
from tools.self_managed_deploy.compose_config import (
    application_addresses,
    bound_container_logs,
    definition_entrypoint,
    election_lua,
    etcd_router,
    node_healthcheck,
    node_postgres_command,
    pin_inline_configs,
    postgres_router,
    primary_gate,
    router_healthcheck,
    router_readiness,
)
from tools.self_managed_deploy.data_services import _valid_node_address, coordination_services, validate_stage_keys
from tools.self_managed_deploy.env_config import AI_PROVIDERS, validate_ai_config
from tools.self_managed_deploy.identity import configure_identity, is_hostname
from tools.self_managed_deploy.ingress import (
    CADDY_IMAGE,
    CAPTURE_HEALTH_PATH,
    INGRESS_MODES,
    STABLE_CHUNK_CACHE,
    capture_failover,
    capture_health_route,
    capture_retry_route,
    trusted_networks,
    upstream_headers,
)
from tools.self_managed_deploy.reader import Reader
from tools.self_managed_deploy.realtime_cohorts import SEEDER, configure_cohort_serving, configure_realtime_cohorts
from tools.self_managed_deploy.replay_renderer import configure_replay_renderer
from tools.self_managed_deploy.snuffle import configure_snuffle
from tools.self_managed_deploy.workflows import configure_workflows

DEFINITION_WORKERS = {"property-defs-rs", "property-defs-ai"}
DEFINITION_BATCH_SETTINGS = {
    "PRODUCER_DRAIN_INTERVAL_SECS": "1",
    "MAX_ISSUE_PERIOD": "3",
    "KAFKA_CONSUMER_AUTO_COMMIT": "false",
    "KAFKA_CONSUMER_OFFSET_RESET": "earliest",
    "PERSONHOG_ADDR": "http://personhog-router:50052",
}

STATE_SERVICES = {
    "db",
    "clickhouse",
    "etcd",
    "kafka",
    "objectstorage",
    "redis7",
    "seaweedfs",
    "temporal",
    "valkey",
    "zookeeper",
    "temporal-admin-tools",
    "temporal-ui",
}
INIT_SERVICES = {
    "behavioral-cohorts-migrate",
    "cyclotron-node-migrate",
    "kafka-init",
    "personhog-etcd-init",
    "personhog-tables-ready",
}
POSTGRES_URL_KEYS = {
    "DATABASE_URL",
    "PERSONS_DATABASE_URL",
    "PERSONS_URL",
    "PERSONS_DB_READER_URL",
    "PERSONS_DB_WRITER_URL",
    "PERSONS_READ_DATABASE_URL",
    "PERSONS_WRITE_DATABASE_URL",
    "PRIMARY_DATABASE_URL",
    "FALLBACK_DATABASE_URL",
    "READ_DATABASE_URL",
    "WRITE_DATABASE_URL",
}
NODE_KAFKA_CLIENTS = (
    "CONSUMER",
    "PRODUCER",
    "CDP_PRODUCER",
    "WARPSTREAM_PRODUCER",
    "MONITORING_PRODUCER",
    "METRICS_PRODUCER",
    "WAREHOUSE_PRODUCER",
    "INGESTION_UPSTREAM_PRODUCER",
    "INGESTION_DOWNSTREAM_PRODUCER",
    "INGESTION_SESSIONREPLAY_PRODUCER",
    "WARPSTREAM_INGESTION_PRODUCER",
    "WARPSTREAM_LOGS_PRODUCER",
    "WARPSTREAM_METRICS_PRODUCER",
    "WARPSTREAM_CYCLOTRON_PRODUCER",
    "MSK_CDP_INTAKE_PRODUCER",
)
REDIS_URL_KEYS = {"ISSUE_BUCKETS_REDIS_URL"}
CLICKHOUSE_HOST_KEYS = {"CLICKHOUSE_HOST", "CLICKHOUSE_LOGS_CLUSTER_HOST"}
REDIS_HOST_KEYS = {
    "CDP_REDIS_HOST",
    "COOKIELESS_REDIS_HOST",
    "LOGS_REDIS_HOST",
    "METRICS_REDIS_HOST",
    "SESSION_RECORDING_API_REDIS_HOST",
    "TRACES_REDIS_HOST",
}
KAFKA_HOST_KEYS = {"KAFKA_HOSTS", "KAFKA_INGESTION_PRODUCER_METADATA_BROKER_LIST", "OUTPUT_KAFKA_HOSTS"}
REQUIRED_ENDPOINTS = {
    "postgres_url",
    "postgres_hosts",
    "postgres_superuser_password",
    "postgres_replication_password",
    "clickhouse_hosts",
    "clickhouse_user",
    "clickhouse_password",
    "clickhouse_migrations_password",
    "kafka_hosts",
    "redis_hosts",
    "flags_redis_hosts",
    "valkey_hosts",
    "valkey_url",
    "redis_url",
    "flags_redis_url",
    "valkey_host",
    "valkey_port",
    "seaweedfs_hosts",
    "seaweedfs_database_password",
    "batch_export_stage_access_key_id",
    "batch_export_stage_secret_access_key",
    "object_storage_access_key_id",
    "object_storage_secret_access_key",
    "object_storage_region",
    "object_storage_public_endpoint",
    "session_replay_access_key_id",
    "session_replay_secret_access_key",
    "session_replay_region",
    "temporal_hosts",
    "temporal_database_password",
    "etcd_endpoints",
    "domain",
}


DEFAULT_INGRESS_NETWORK = "172.30.255.248/29"

WEB_INGRESS = """@sessionRead {
            method GET
            path /api/users/@me/
        }
        reverse_proxy @sessionRead web-ingress:8000 {
            @sessionUnavailable status 500 502 503 504
            handle_response @sessionUnavailable {
                reverse_proxy web-ingress:8000
            }
        }
        reverse_proxy web-ingress:8000"""


def _configure_proxy_network(config: dict[str, Any], subnet: str, *, external_host: str | None = None) -> None:
    network = ipaddress.ip_network(subnet)
    if (
        not isinstance(network, ipaddress.IPv4Network)
        or not network.is_private
        or network.is_loopback
        or network.is_link_local
        or network.prefixlen != 29
    ):
        raise ValueError("Choose a separate private IPv4 /29 network for Caddy.")
    services = config["services"]
    if "web" not in services or "proxy" not in services:
        return
    proxy_ip = str(network[2])
    dynamic_range = str(ipaddress.ip_network(f"{network[4]}/30"))
    config.setdefault("networks", {})["ingress"] = {
        "internal": True,
        "ipam": {"config": [{"subnet": str(network), "gateway": str(network[1]), "ip_range": dynamic_range}]},
    }
    services["proxy"].setdefault("networks", {"default": None})["ingress"] = {"ipv4_address": proxy_ip}
    services["web"].setdefault("networks", {"default": None})["ingress"] = {"aliases": ["web-ingress"]}
    for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
        if name in services:
            services[name].setdefault("environment", {}).update(TRUSTED_PROXIES=proxy_ip, TRUST_ALL_PROXIES="false")
    if "livestream" in services:
        live = services["livestream"]
        live.setdefault("networks", {"default": None})["ingress"] = {"aliases": ["livestream-ingress"]}
        live.setdefault("environment", {}).update(
            LIVESTREAM_IS_BEHIND_PROXY="true",
            LIVESTREAM_TRUST_ALL_PROXIES="false",
            LIVESTREAM_TRUSTED_PROXIES=f"{proxy_ip}/32",
        )
    proxy_env = services["proxy"].setdefault("environment", {})
    if "CADDYFILE" in proxy_env:
        routed = (
            proxy_env["CADDYFILE"]
            .replace("reverse_proxy web:8000", WEB_INGRESS)
            .replace("reverse_proxy livestream:8080 {", "reverse_proxy livestream-ingress:8080 {")
        )
        proxy_env["CADDYFILE"] = upstream_headers(routed, external_host=external_host)


def _configure_application_host(rendered: dict[str, Any], endpoints: dict[str, Any], node: str, mode: str) -> None:
    services = rendered["services"]
    leader = services.get("personhog-leader")
    if leader is None and "app_addresses" not in endpoints:
        return
    addresses = application_addresses(endpoints.get("app_addresses"))
    subnet = ipaddress.ip_network(endpoints.get("ingress_network", DEFAULT_INGRESS_NETWORK))
    if any(ipaddress.ip_address(addr) in subnet for addr in addresses.values()):
        raise ValueError("Use an ingress_network that does not overlap app_addresses.")
    if placement := endpoint_layout(endpoints):
        if any(ipaddress.ip_address(ip) in subnet for ip in placement.addresses.values()):
            raise ValueError("Use an ingress_network that does not overlap compact hosts.")
        data_hosts = [member["address"] for member in placement.coordination]
    else:
        data_hosts = [host.rsplit(":", 1)[0] for host in _parse_postgres_hosts(str(endpoints["postgres_hosts"]))]
        clickhouse_hosts = [
            host.rsplit(":", 1)[0] for host in _parse_clickhouse_hosts(str(endpoints["clickhouse_hosts"]))
        ]
        if set(addresses.values()).intersection([*data_hosts, *clickhouse_hosts]):
            raise ValueError("app_addresses must be separate from data node addresses.")
        expected = {
            "etcd_endpoints": ",".join(f"http://{host}:2379" for host in data_hosts),
            "kafka_hosts": ",".join(f"{host}:9092" for host in data_hosts),
        }
        for field, value in expected.items():
            if endpoints[field] != value:
                raise ValueError(f"{field} must use the configured data nodes.")
    ip = addresses[node]
    if leader is not None:
        leader.setdefault("environment", {}).update(
            POD_NAME=f"personhog-leader-{node}", POD_IP=ip, GRPC_ADDRESS="0.0.0.0:50053"
        )
        leader["entrypoint"] = ["/usr/local/bin/personhog-leader"]
        leader["ports"] = [f"{ip}:50053:50053"]
        leader["environment"]["FENCING_LANES"] = "4"
        leader["environment"]["KAFKA_PRODUCER_TOPIC_METADATA_REFRESH_INTERVAL_MS"] = "500"
        leader["stop_grace_period"] = "90s"
        rendered["configs"]["etcd-haproxy"] = {"content": etcd_router(data_hosts)}
        services["etcd-router"] = {
            "image": "haproxy:3.2.27-alpine",
            "restart": "unless-stopped",
            "configs": [{"source": "etcd-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"}],
            "healthcheck": router_healthcheck(),
        }
        for name, service in services.items():
            if (
                name.startswith("personhog-")
                and name not in INIT_SERVICES
                and "ETCD_ENDPOINTS" in service.get("environment", {})
            ):
                service["environment"]["ETCD_ENDPOINTS"] = "http://etcd-router:2379"
                service.setdefault("depends_on", {})["etcd-router"] = {"condition": "service_healthy"}
    for router in ("personhog-router", "personhog-router-leader"):
        if router in services:
            services[router]["entrypoint"] = ["/usr/local/bin/personhog-router"]
            services[router]["stop_grace_period"] = "35s"
    if "personhog-router-leader" in services:
        services["personhog-router-leader"].setdefault("environment", {})["POD_NAME"] = f"router-{node}"
    if mode != "direct":
        services["proxy"]["ports"] = [f"{ip}:80:80"]


def render_multihost_compose(
    compose_config: dict[str, Any],
    endpoints: dict[str, Any],
    ingress_mode: str,
    node_name: str = "app-1",
    build_context: str = ".",
    ai_config: dict[str, str] | None = None,
    geoip_directory: Path | None = None,
) -> dict[str, Any]:
    if ingress_mode not in INGRESS_MODES:
        raise ValueError(f"unsupported ingress mode: {ingress_mode}")
    if node_name not in {"app-1", "app-2"}:
        raise ValueError("node_name must be app-1 or app-2")

    missing = sorted(key for key in REQUIRED_ENDPOINTS if not str(endpoints.get(key, "")).strip())
    if missing:
        raise ValueError(f"missing required external endpoints: {', '.join(missing)}")
    _validate_endpoint_values(endpoints)
    placement = endpoint_layout(endpoints)
    compact = placement is not None
    retry_v1 = endpoints.get("capture_v1_retry", False)
    if not isinstance(retry_v1, bool) or (retry_v1 and not compact):
        raise ValueError("Use a boolean capture_v1_retry and enable it only for a compact deployment.")
    if compact and ingress_mode == "direct":
        raise ValueError("Use lb or lb-source with compact deployments.")
    if ingress_mode == "lb-source" and (endpoints.get("trusted_proxy_cidrs") or not endpoints.get("app_addresses")):
        raise ValueError("Ingress mode lb-source requires private app_addresses and no trusted_proxy_cidrs.")

    rendered = deepcopy(compose_config)
    services = rendered.get("services")
    if not isinstance(services, dict):
        raise ValueError("Compose config must contain a services mapping")

    if compact and not {"proxy", "web", "capture"} <= services.keys():
        raise ValueError("Compact deployments require both web and event capture.")
    for service_name in STATE_SERVICES:
        services.pop(service_name, None)

    rendered.setdefault("configs", {})["clickhouse-haproxy"] = {
        "content": _render_clickhouse_router_config(str(endpoints["clickhouse_hosts"]), compact=compact)
    }
    rendered["configs"]["postgres-haproxy"] = {
        "content": _render_postgres_router_config(str(endpoints["postgres_hosts"]), compact=compact)
    }
    rendered["configs"]["postgres-election"] = {"content": election_lua("postgresql_primary_nodes")}
    rendered["configs"]["redis-election"] = {"content": election_lua("redis_primary_nodes")}
    rendered["configs"]["redis-haproxy"] = {
        "content": _render_redis_router_config(
            str(endpoints["redis_hosts"]), str(endpoints["redis_url"]), compact=compact
        )
    }
    rendered["configs"]["flags-redis-haproxy"] = {
        "content": _render_redis_router_config(
            str(endpoints["flags_redis_hosts"]), str(endpoints["flags_redis_url"]), redis_port=6380, compact=compact
        )
    }
    rendered["configs"]["valkey-haproxy"] = {
        "content": _render_redis_router_config(
            str(endpoints["valkey_hosts"]), str(endpoints["valkey_url"]), redis_port=6381, compact=compact
        )
    }
    rendered["configs"]["seaweedfs-haproxy"] = {
        "content": _render_seaweedfs_router_config(str(endpoints["seaweedfs_hosts"]), compact=compact)
    }
    rendered["configs"]["temporal-haproxy"] = {
        "content": _render_temporal_router_config(str(endpoints["temporal_hosts"]), compact=compact)
    }
    services["clickhouse-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": "unless-stopped",
        "configs": [{"source": "clickhouse-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"}],
        "healthcheck": router_healthcheck(),
    }
    services["postgres-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": "unless-stopped",
        "configs": [
            {"source": "postgres-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"},
            {"source": "postgres-election", "target": "/usr/local/etc/haproxy/election.lua"},
        ],
        "healthcheck": router_healthcheck(),
    }
    services["redis-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": "unless-stopped",
        "configs": [
            {"source": "redis-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"},
            {"source": "redis-election", "target": "/usr/local/etc/haproxy/election.lua"},
        ],
        "healthcheck": router_healthcheck(),
    }
    services["flags-redis-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": "unless-stopped",
        "configs": [
            {"source": "flags-redis-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"},
            {"source": "redis-election", "target": "/usr/local/etc/haproxy/election.lua"},
        ],
        "healthcheck": router_healthcheck(),
    }
    services["valkey-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": "unless-stopped",
        "configs": [
            {"source": "valkey-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"},
            {"source": "redis-election", "target": "/usr/local/etc/haproxy/election.lua"},
        ],
        "healthcheck": router_healthcheck(),
    }
    services["seaweedfs-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": "unless-stopped",
        "configs": [{"source": "seaweedfs-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"}],
        "healthcheck": {
            "test": ["CMD", "haproxy", "-c", "-f", "/usr/local/etc/haproxy/haproxy.cfg"],
            "interval": "10s",
            "timeout": "5s",
            "retries": 3,
        },
    }
    services["temporal-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": "unless-stopped",
        "configs": [{"source": "temporal-haproxy", "target": "/usr/local/etc/haproxy/haproxy.cfg"}],
        "healthcheck": router_healthcheck(),
    }

    _normalize_repository_paths(services, build_context)
    services["flags-cache-builder"] = {
        "image": "posthog-flags-cache-builder:local",
        "build": {
            "context": f"{build_context.rstrip('/')}/rust",
            "args": {"BIN": "flags-cache-builder", "BUILD_FEATURES": "feature-flags/flags-cache-builder"},
        },
        "restart": "unless-stopped",
        "healthcheck": {
            "test": ["CMD", "curl", "-f", "http://localhost:9090/_readiness"],
            "interval": "10s",
            "timeout": "5s",
            "retries": 3,
            "start_period": "20s",
        },
        "environment": {
            "KAFKA_HOSTS": str(endpoints["kafka_hosts"]),
            "KAFKA_CONSUMER_GROUP": "flags-cache-builder",
            "KAFKA_CONSUMER_TOPIC": "flags_cache_invalidation",
            "READ_DATABASE_URL": str(endpoints["postgres_url"]),
            "FLAGS_REDIS_URL": str(endpoints["flags_redis_url"]),
            "OBJECT_STORAGE_BUCKET": "posthog-files",
            "OBJECT_STORAGE_REGION": str(endpoints["object_storage_region"]),
            "OBJECT_STORAGE_ENDPOINT": "http://seaweedfs-router:8333",
            "AWS_ACCESS_KEY_ID": str(endpoints["object_storage_access_key_id"]),
            "AWS_SECRET_ACCESS_KEY": str(endpoints["object_storage_secret_access_key"]),
        },
    }

    _configure_cohort_database(services, endpoints)
    configure_realtime_cohorts(rendered, endpoints, node_name)
    _configure_source_builds(services, build_context)
    _configure_geoip_mounts(services, geoip_directory or Path(build_context) / "share")
    if "personhog-replica" in services:
        services["personhog-replica"].setdefault("environment", {})["PG_TEST_BEFORE_ACQUIRE"] = "true"

    if node_name != "app-1":
        for service_name in INIT_SERVICES:
            services.pop(service_name, None)

    for service_name, service in services.items():
        if not isinstance(service, dict):
            continue
        if service_name.startswith("personhog-") and service_name not in INIT_SERVICES:
            metrics = service.get("environment", {}).get("METRICS_PORT")
            if metrics:
                if not str(metrics).isdigit() or not 1 <= int(metrics) <= 65535:
                    raise ValueError(f"Invalid metrics port on {service_name}")
                service["healthcheck"] = {
                    "test": ["CMD", "curl", "-fsS", "--max-time", "4", f"http://127.0.0.1:{metrics}/_readiness"],
                    "interval": "10s",
                    "timeout": "6s",
                    "start_period": "120s",
                    "retries": 6,
                }
        existing_dependencies = service.get("depends_on", {})
        if isinstance(existing_dependencies, dict):
            dependencies = {name: value for name, value in existing_dependencies.items() if name in services}
        elif isinstance(existing_dependencies, list):
            dependencies = {
                name: {"condition": "service_started"} for name in existing_dependencies if name in services
            }
        else:
            dependencies = {}
        if service_name not in INIT_SERVICES:
            for job in INIT_SERVICES:
                dependencies.pop(job, None)
        _replace_external_endpoints(service, endpoints)
        if service.get("image") == "private-posthog-node:local":
            environment = service.setdefault("environment", {})
            for client in NODE_KAFKA_CLIENTS:
                environment[f"KAFKA_{client}_METADATA_BROKER_LIST"] = str(endpoints["kafka_hosts"])
        if service_name == "plugins":
            service.setdefault("environment", {}).setdefault(
                "KAFKA_MSK_CDP_INTAKE_PRODUCER_SECURITY_PROTOCOL", "plaintext"
            )
        if service_name == "livestream":
            service.setdefault("environment", {}).update(
                LIVESTREAM_CONSUMERS_EVENT_BROKERS=str(endpoints["kafka_hosts"]),
                LIVESTREAM_REDIS_ADDRESS="redis-router",
                LIVESTREAM_REDIS_PORT="6379",
                LIVESTREAM_REDIS_USERNAME=_url_username(str(endpoints["redis_url"])) or "default",
                LIVESTREAM_REDIS_PASSWORD=_url_password(str(endpoints["redis_url"])),
                LIVESTREAM_REDIS_TLS="false",
                LIVESTREAM_REDIS_REQUIRED="true",
                LIVESTREAM_REDIS_USE_PUB_SUB="true",
                LIVESTREAM_JWT_AUTHORIZATION_URL="http://web:8000/api/livestream/authorize/",
                LIVESTREAM_CORS_ALLOW_ORIGINS=f"https://{endpoints['domain']}",
                LIVESTREAM_CONSUMERS_SESSION_RECORDING_BROKERS=str(endpoints["kafka_hosts"]),
            )
            signing_key = endpoints.get("livestream_authorization_signing_key")
            if signing_key is not None:
                if not isinstance(signing_key, str) or not re.fullmatch(r"[a-f0-9]{96}", signing_key):
                    raise ValueError("Use a dedicated 48-byte hex livestream_authorization_signing_key.")
                for target in ("web", "livestream"):
                    services[target].setdefault("environment", {})["LIVESTREAM_AUTHORIZATION_SIGNING_KEYS"] = (
                        signing_key
                    )
        if service_name in {"cymbal", "cymbal-resolution"}:
            for key in ("OBJECT_STORAGE_ACCESS_KEY_ID", "OBJECT_STORAGE_SECRET_ACCESS_KEY"):
                if key in service.get("environment", {}):
                    service["environment"][key] = endpoints[key.replace("OBJECT_STORAGE", "CYMBAL").lower()]
        if service_name == SEEDER:
            service["environment"].update(
                CLICKHOUSE_USER=Reader.COHORTS.username, CLICKHOUSE_PASSWORD=Reader.COHORTS.password(endpoints)
            )
        elif _uses_clickhouse(service):
            clickhouse_environment = service.setdefault("environment", {})
            clickhouse_environment["CLICKHOUSE_USER"] = str(endpoints["clickhouse_user"])
            clickhouse_environment["CLICKHOUSE_PASSWORD"] = str(endpoints["clickhouse_password"])
        if service_name in {"web", "worker", "temporal-django-worker"}:
            service.setdefault("environment", {})["TEMPORAL_HOST"] = "temporal-router"
        if service_name in {"web", "worker", "temporal-django-worker", "feature-flags"}:
            service.setdefault("environment", {})["FLAGS_REDIS_URL"] = _redis_router_url(
                str(endpoints["flags_redis_url"]), "flags-redis-router", 6380
            )
        _rewrite_initialization_command(service_name, service, endpoints)
        if service_name in {"web", "worker", "temporal-django-worker"}:
            environment = service.setdefault("environment", {})
            environment["BATCH_EXPORT_OBJECT_STORAGE_ENDPOINT"] = "http://seaweedfs-router:8333"
            environment["BATCH_EXPORT_INTERNAL_STAGING_BUCKET"] = "posthog-stage"
            environment["BATCH_EXPORTS_FILE_DOWNLOAD_BUCKET"] = "posthog-files"
            environment["BATCH_EXPORTS_FILE_DOWNLOAD_REGION"] = str(endpoints["object_storage_region"])
            if service_name == "temporal-django-worker":
                environment["OBJECT_STORAGE_ENABLED"] = "true"
                stage_key, stage_secret = validate_stage_keys(endpoints)
                environment["BATCH_EXPORT_STAGE_ACCESS_KEY_ID"] = stage_key
                environment["BATCH_EXPORT_STAGE_SECRET_ACCESS_KEY"] = stage_secret
                environment["BATCH_EXPORT_CLICKHOUSE_OBJECT_STORAGE_ENDPOINT"] = "http://127.0.0.1:18334"
            environment["BATCH_EXPORT_OBJECT_STORAGE_REGION"] = str(endpoints["object_storage_region"])
            environment["OBJECT_STORAGE_REGION"] = str(endpoints["object_storage_region"])
        if service_name in INIT_SERVICES:
            service["profiles"] = ["init"]
        if service_name == "kafka-init":
            environment = service.setdefault("environment", {})
            environment["KAFKA_TOPIC_REPLICATION_FACTOR"] = str(placement.brokers if placement else 3)
            if compact:
                environment["KAFKA_MANAGED_TOPICS"] = "1"
            environment["KAFKA_EVENT_PARTITIONS"] = str(
                placement.partitions if placement else len(_parse_clickhouse_hosts(str(endpoints["clickhouse_hosts"])))
            )
            service["entrypoint"] = ["/bin/sh"]
            service["command"] = ["/init-topics.sh"]
            service.setdefault("volumes", []).append(
                {
                    "type": "bind",
                    "source": str(Path(build_context).resolve() / "docker/kafka/init-topics.sh"),
                    "target": "/init-topics.sh",
                    "read_only": True,
                }
            )
        if _uses_clickhouse(service):
            dependencies["clickhouse-router"] = {"condition": "service_healthy"}
        if _uses_postgres(service):
            dependencies["postgres-router"] = {"condition": "service_healthy"}
        if service_name == "livestream" or _uses_redis(service):
            dependencies["redis-router"] = {"condition": "service_healthy"}
        if _uses_flags_redis(service):
            dependencies["flags-redis-router"] = {"condition": "service_healthy"}
        if _uses_valkey(service):
            dependencies["valkey-router"] = {"condition": "service_healthy"}
        if _uses_object_storage(service):
            dependencies["seaweedfs-router"] = {"condition": "service_healthy"}
        if service_name == "proxy":
            dependencies["seaweedfs-router"] = {"condition": "service_healthy"}
        if _uses_temporal(service):
            dependencies["temporal-router"] = {"condition": "service_healthy"}
        if dependencies:
            service["depends_on"] = dependencies
        else:
            service.pop("depends_on", None)

    web = services.get("web")
    if isinstance(web, dict):
        web["command"] = ["./bin/docker-server"]
        web["healthcheck"] = {
            "test": [
                "CMD",
                "python",
                "-c",
                "import http.client, os, urllib.parse; "
                "connection = http.client.HTTPConnection('127.0.0.1', 8000, timeout=6); "
                "connection.request('GET','/_readyz',headers={'Host':urllib.parse.urlsplit(os.environ['SITE_URL']).netloc}); "
                "raise SystemExit(connection.getresponse().status != 200)",
            ],
            "interval": "10s",
            "timeout": "9s",
            "retries": 6,
            "start_period": "180s",
        }
        if "proxy" in services:
            services["proxy"].setdefault("depends_on", {})["web"] = {"condition": "service_healthy"}
        _remove_compose_mounts(web)

    worker = services.get("worker")
    if isinstance(worker, dict):
        worker["command"] = ["./bin/docker-worker-celery"]
        celery_beat = deepcopy(worker)
        celery_beat["command"] = ["./bin/docker-worker-beat"]
        celery_beat.pop("profiles", None)
        celery_beat.pop("healthcheck", None)
        celery_beat["restart"] = "unless-stopped"
        celery_beat["environment"]["CELERY_REDBEAT_REDIS_URL"] = _redis_router_url(str(endpoints["redis_url"]))
        services["celery-beat"] = celery_beat

    temporal_worker = services.get("temporal-django-worker")
    if isinstance(temporal_worker, dict):
        temporal_worker["command"] = ["./bin/temporal-django-worker"]
        _remove_compose_mounts(temporal_worker)

    logs_ingestion = services.get("ingestion-logs")
    if isinstance(logs_ingestion, dict):
        metrics_ingestion = deepcopy(logs_ingestion)
        metrics_environment = metrics_ingestion.setdefault("environment", {})
        metrics_environment["PLUGIN_SERVER_MODE"] = "ingestion-metrics"
        redis_url = _redis_router_url(str(endpoints["redis_url"]))
        metrics_environment["METRICS_REDIS_HOST"] = _url_host(redis_url)
        metrics_environment["METRICS_REDIS_PORT"] = str(_url_port(redis_url, 6379))
        metrics_environment["METRICS_REDIS_TLS"] = str(urlsplit(redis_url).scheme == "rediss").lower()
        redis_password = _url_password(str(endpoints["redis_url"]))
        if redis_password is not None:
            metrics_environment["METRICS_REDIS_PASSWORD"] = redis_password
        services["ingestion-metrics"] = metrics_ingestion

    _configure_node_redis(services, _redis_router_url(str(endpoints["redis_url"])))
    _configure_ingress(services, endpoints, ingress_mode)
    _configure_proxy_network(
        rendered,
        endpoints.get("ingress_network", DEFAULT_INGRESS_NETWORK),
        external_host=endpoints["domain"] if ingress_mode != "direct" else None,
    )
    _apply_service_environment_overrides(services, endpoints)
    discovery = endpoints.get("analytics_worker_discovery", "static")
    if discovery == "docker-dns" and compact:
        configure_analytics_dns(services)
    elif discovery != "static":
        raise ValueError("Use static discovery or select docker-dns on compact application hosts.")
    configure_model_field_keys(services)
    # Capture reads billing sets even when the secondary quota cache is disabled. Keep restored
    # billing keys out of both event paths. Replay also uses its prefix for overload routing.
    for name in ("capture", "capture-ai"):
        if name in services:
            capture_env = services[name].setdefault("environment", {})
            capture_env["REDIS_KEY_PREFIX"] = (capture_env.get("REDIS_KEY_PREFIX") or "") + "self-managed/"
    if ingress_mode != "direct" and "web" in services and "capture" in services:
        web_env = services["web"]["environment"]
        if str(web_env.setdefault("CAPTURE_INTERNAL_URL", "http://capture:3000")).rstrip("/") != "http://capture:3000":
            raise ValueError(
                "CLB health checks require web.CAPTURE_INTERNAL_URL to point to the local capture service."
            )
        if "capture-standby" in services or services["capture"].get("ports"):
            raise ValueError("Use a single internal capture service as the standby template.")
        proxy_env = services["proxy"]["environment"]
        proxy_env["CADDYFILE"] = capture_failover(proxy_env["CADDYFILE"])
        if compact:
            proxy_env["CADDYFILE"] = capture_health_route(proxy_env["CADDYFILE"])
            if retry_v1:
                proxy_env["CADDYFILE"] = capture_retry_route(proxy_env["CADDYFILE"], endpoints["domain"])
        services["capture"].setdefault("environment", {})["CAPTURE_DRAIN_FOR_PROXY"] = "true"
        services["capture-standby"] = deepcopy(services["capture"])
    for worker in DEFINITION_WORKERS.intersection(services):
        service = services[worker]
        configure_definition_worker(service)
        if (
            placement
            and service.get("image") == "private-posthog-property-defs-rs:local"
            and not service.get("entrypoint")
        ):
            service["entrypoint"] = definition_entrypoint(
                placement.kafka, [n["broker_port"] for n in placement.kafka_nodes]
            )
    _configure_application_host(rendered, endpoints, node_name, ingress_mode)
    event_price = endpoints.get("event_price_fen_per_million", 0)
    if type(event_price) is not int or event_price < 0:
        raise ValueError("event_price_fen_per_million must be a nonnegative integer")
    layout = clickhouse_layout_environment(endpoints)
    capacity = capacity_environment(endpoints)
    for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
        if name in services:
            services[name]["environment"]["SELF_MANAGED_EVENT_PRICE_FEN_PER_MILLION"] = str(event_price)
            services[name]["environment"].update(layout)
            services[name]["environment"].update(capacity)
    if node_name == "app-1" and "web" in services:
        migrator = deepcopy(services["web"])
        migrator.pop("build", None)
        migrator.pop("healthcheck", None)
        migrator.pop("ports", None)
        migrator.get("networks", {}).pop("ingress", None)
        migrator["depends_on"] = {
            name: condition
            for name, condition in migrator.get("depends_on", {}).items()
            if name.endswith("-router") and name != "personhog-router"
        }
        migrator.update(command=["./bin/migrate"], profiles=["init"], restart="no")
        _configure_migration_credentials(migrator["environment"], endpoints)
        services["migrator"] = migrator
    configure_workflows(services, endpoints)
    configure_replay_renderer(rendered, endpoints, build_context)
    configure_snuffle(services, endpoints, build_context)
    _configure_signal_flags(services)
    configure_cohort_serving(services, endpoints)
    configure_identity(services, endpoints)
    if ai_config is not None:
        tokens = endpoints.get("private_ai_tokens")
        if "private_ai_tokens" in endpoints and (
            not isinstance(tokens, dict)
            or set(tokens) != {"app-1", "app-2"}
            or any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value) for value in tokens.values())
            or tokens["app-1"] == tokens["app-2"]
        ):
            raise ValueError("Set distinct 32-byte hex gateway tokens for app-1 and app-2.")
        _configure_private_ai(services, ai_config, build_context, token=tokens[node_name] if tokens else None)
    _retain_referenced_volumes(rendered, services)
    if placement:
        if "cymbal" in services:
            services["cymbal"].update(init=True, stop_grace_period="45s")
        if "snuffle" in services:
            services["snuffle"]["init"] = True
        for service in services.values():
            if (
                service.get("image") == "private-posthog-node:local"
                and service.get("command") == ["node", "nodejs/dist/index.js"]
                and service.get("environment", {}).get("DATABASE_URL")
            ):
                service["command"] = node_postgres_command()
        members = coordination_services(placement.coordination, node_name)
        services.update(members)
        for service in members.values():
            for mount in service["volumes"]:
                rendered.setdefault("volumes", {})[mount.split(":")[0]] = {}
        placement.configure_host(rendered, "app", node_name)
    bound_container_logs(rendered)
    pin_inline_configs(rendered)
    return rendered


def configure_model_field_keys(services: dict[str, Any]) -> None:
    if "web" not in services:
        return
    keys = services["web"].get("environment", {}).get("ENCRYPTION_SALT_KEYS")
    if not isinstance(keys, str) or any(
        len(item.strip().encode()) != 32 or item.strip() == "00beef00" * 4 for item in keys.split(",")
    ):
        raise ValueError("Set ENCRYPTION_SALT_KEYS in the shared app environment to private 32-byte keys.")
    for name in ("worker", "celery-beat", "temporal-django-worker", "plugins", "ingestion-logs"):
        if name in services:
            services[name].setdefault("environment", {})["ENCRYPTION_SALT_KEYS"] = keys
    if "ingestion-metrics" in services:
        services["ingestion-metrics"].get("environment", {}).pop("ENCRYPTION_SALT_KEYS", None)


def _configure_node_redis(services: dict[str, Any], url: str) -> None:
    # These ioredis pools ignore the separate password field. A blank host selects
    # REDIS_URL, except in the recording API which passes the host straight to ioredis.
    for service in services.values():
        if service.get("image") != "private-posthog-node:local":
            continue
        env = service.setdefault("environment", {})
        env["REDIS_URL"] = url
        for prefix in ("COOKIELESS", "LOGS", "TRACES", "METRICS"):
            key = f"{prefix}_REDIS_HOST"
            if key in env:
                env[key] = ""
                env.pop(f"{prefix}_REDIS_PASSWORD", None)
        if "SESSION_RECORDING_API_REDIS_HOST" in env:
            env["SESSION_RECORDING_API_REDIS_HOST"] = url
            env.pop("SESSION_RECORDING_API_REDIS_PASSWORD", None)


def _configure_signal_flags(services: dict[str, Any]) -> None:
    flags = {"logs-metrics-snuffle-api", "metrics-query-languages"} if "snuffle" in services else set()
    for service, prefix, product in (("ingestion-logs", "LOGS", "logs"), ("ingestion-traces", "TRACES", "tracing")):
        if service not in services:
            continue
        environment = services[service].setdefault("environment", {})
        flags.add("logs-settings-custom-retention")
        if product == "tracing":
            flags.add("tracing-settings-retention")
        teams = environment.setdefault(f"{prefix}_RETENTION_ENABLED_TEAMS", "*")
        disabled = str(environment.get(f"{prefix}_RETENTION_KILLSWITCH", "false")).lower() != "false"
        if teams == "*" and not disabled:
            flags.add(f"{product}-settings-retention-rules")

    if not flags:
        return
    for service in ("web", "worker", "celery-beat", "temporal-django-worker", "migrator"):
        if service not in services:
            continue
        environment = services[service].setdefault("environment", {})
        for key in ("PERSISTED_FEATURE_FLAGS", "POSTHOG_FEATURE_FLAGS_FORCE_ENABLED"):
            existing = {flag.strip() for flag in environment.get(key, "").split(",") if flag.strip()}
            environment[key] = ",".join(sorted(existing | flags))


CAPACITY_KEYS = {"log_query_max_bytes", "replay_requests_per_minute", "replay_requests_per_hour"}


def capacity_environment(endpoints: dict[str, Any]) -> dict[str, str]:
    limits = endpoints.get("resource_limits", {})
    if not isinstance(limits, dict) or not limits.keys() <= CAPACITY_KEYS:
        raise ValueError(
            "Use only log_query_max_bytes, replay_requests_per_minute and replay_requests_per_hour under resource_limits."
        )
    result = {}
    for name, value in limits.items():
        if type(value) is not int or not 0 < value < 2**63:
            raise ValueError(f"resource_limits.{name} must be a positive integer below 2^63.")
        result[f"SELF_MANAGED_{name.upper()}"] = str(value)
    return result


def clickhouse_layout_environment(endpoints: dict[str, Any]) -> dict[str, str]:
    shard_signals = endpoints.get("shard_logs_and_traces", False)
    if not isinstance(shard_signals, bool):
        raise ValueError("shard_logs_and_traces must be a boolean")
    dual_write = endpoints.get("native_json_dual_write", True)
    if not isinstance(dual_write, bool):
        raise ValueError("native_json_dual_write must be a boolean")
    return {
        "SELF_MANAGED_EVENTS_SINGLE_WRITE": str(not dual_write).lower(),
        "SELF_MANAGED_CLICKHOUSE_CLUSTER": "true",
        "SELF_MANAGED_SHARD_LOGS_AND_TRACES": str(shard_signals).lower(),
    }


def _configure_migration_credentials(environment: dict[str, Any], endpoints: dict[str, Any]) -> None:
    password = endpoints["clickhouse_migrations_password"]
    if not isinstance(password, str) or not password or password == endpoints["clickhouse_password"]:
        raise ValueError("Set a separate clickhouse_migrations_password for the migration job.")
    environment["CLICKHOUSE_MIGRATIONS_USER"] = "self_managed_migrations"
    environment["CLICKHOUSE_MIGRATIONS_PASSWORD"] = password


def _configure_cohort_database(services: dict[str, Any], endpoints: dict[str, Any]) -> None:
    dedicated = endpoints.get("dedicated_cohort_database", False)
    if not isinstance(dedicated, bool):
        raise ValueError("dedicated_cohort_database must be a boolean")
    if not dedicated:
        return

    url = urlsplit(str(endpoints["postgres_url"]))._replace(path="/behavioral_cohorts").geturl()
    for name, service in services.items():
        environment = service.get("environment", {})
        if "BEHAVIORAL_COHORTS_DATABASE_URL" in environment or name == "plugins":
            service.setdefault("environment", {})["BEHAVIORAL_COHORTS_DATABASE_URL"] = url
        if name == "plugins":
            service["environment"]["COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED"] = "true"
        if name == "feature-flags":
            service.setdefault("environment", {})["BEHAVIORAL_COHORTS_READ_DATABASE_URL"] = url

    services["behavioral-cohorts-migrate"] = {
        "image": "sqlx-migrate",
        "restart": "no",
        "command": ["behavioral-cohorts"],
        "environment": {"BEHAVIORAL_COHORTS_DATABASE_URL": url},
    }


def _configure_source_builds(services: dict[str, Any], build_context: str) -> None:
    for service_name in ("web", "worker", "temporal-django-worker"):
        service = services.get(service_name)
        if isinstance(service, dict):
            service["build"] = {
                "context": build_context,
                "dockerfile": "Dockerfile",
                "args": {"EE_SOURCE": "docker/oss-placeholder", "SELF_MANAGED_LOCAL_FEATURES": "true"},
            }
            service.setdefault("environment", {}).update(SELF_MANAGED_LOCAL_FEATURES="true", OPT_OUT_CAPTURE="1")
            service["image"] = "private-posthog-app:local"
            service["pull_policy"] = "never"

    for service in services.values():
        if not isinstance(service, dict):
            continue
        image = str(service.get("image", "")).rsplit("/", 1)[-1].split(":", 1)[0]
        build = service.get("build")
        args = build.get("args", {}) if isinstance(build, dict) else {}
        if binary := args.get("BIN"):
            if not re.fullmatch(r"[a-z][a-z0-9-]*", binary):
                raise ValueError("Invalid Rust worker binary.")
            if binary == "capture":
                service["healthcheck"] = {
                    "test": [
                        "CMD",
                        "curl",
                        "-fsS",
                        "--noproxy",
                        "*",
                        "--max-time",
                        "2",
                        "-o",
                        "/dev/null",
                        "http://127.0.0.1:3000/_readiness",
                    ],
                    "interval": "10s",
                    "timeout": "3s",
                    "start_period": "60s",
                    "retries": 3,
                }
                service.setdefault("stop_grace_period", "75s")
            if binary == "feature-flags":
                args["SQLX_DATABASES"] = "persons behavioral-cohorts"
            elif binary in {
                "personhog-leader",
                "personhog-identity",
                "personhog-publisher",
                "personhog-replica",
                "personhog-writer",
            }:
                args["SQLX_DATABASES"] = "persons"
            service["build"] = {"context": build_context, "dockerfile": "rust/Dockerfile.self-managed", "args": args}
            tag = "leased" if binary == "cohort-stream-processor" else "local"
            service["image"] = f"private-posthog-{binary}:{tag}"
            service["pull_policy"] = "never"
        elif image == "sqlx-migrate":
            service["build"] = {"context": f"{build_context.rstrip('/')}/rust", "dockerfile": "Dockerfile.sqlx-migrate"}
            service["image"] = "private-posthog-sqlx-migrate:local"
            service["pull_policy"] = "never"
        elif image.endswith("-node"):
            service["build"] = {
                "context": build_context,
                "dockerfile": "Dockerfile.node",
                "target": "node-runtime",
                "args": {"EE_SOURCE": "docker/oss-placeholder"},
            }
            service["image"] = "private-posthog-node:local"
            service["pull_policy"] = "never"
            service.setdefault("environment", {})["SELF_MANAGED_REDIS_FAILOVER"] = "true"
            service["healthcheck"] = node_healthcheck()

    livestream = services.get("livestream")
    if isinstance(livestream, dict):
        livestream["image"] = "private-posthog-livestream:local"
        livestream["pull_policy"] = "never"
        livestream["build"] = {
            "context": f"{build_context.rstrip('/')}/livestream",
            "dockerfile": "Dockerfile.self-managed",
        }


def _configure_geoip_mounts(services: dict[str, Any], directory: Path) -> None:
    for service in services.values():
        volumes = service.get("volumes", [])
        env_key = {
            "private-posthog-node:local": "MMDB_FILE_LOCATION",
            "private-posthog-livestream:local": "LIVESTREAM_MMDB_PATH",
        }.get(service.get("image"))
        if env_key:
            service.setdefault("environment", {})[env_key] = "/share/GeoLite2-City.mmdb"
            if not any(isinstance(m, dict) and m.get("target") == "/share" for m in volumes):
                volumes.append({"type": "bind", "source": str(directory), "target": "/share"})
                service["volumes"] = volumes
        for mount in volumes.copy():
            if not isinstance(mount, dict) or mount.get("type") != "bind" or mount.get("target") != "/share":
                continue
            source = directory.resolve()
            volumes.remove(mount)
            for filename in ("GeoLite2-City.mmdb", "GeoLite2-City.json"):
                path = source / filename
                if filename.endswith(".json") and not path.is_file():
                    continue
                volumes.append(
                    {
                        "type": "bind",
                        "source": str(path),
                        "target": f"/share/{filename}",
                        "read_only": True,
                        "bind": {"create_host_path": False},
                    }
                )


def _normalize_repository_paths(services: dict[str, Any], build_context: str) -> None:
    root = Path(build_context).resolve()
    legacy_prefix = root / "posthog"

    def normalize(path_value: Any) -> Any:
        if not isinstance(path_value, str):
            return path_value
        path = Path(path_value).resolve()
        if not path.is_absolute():
            return path_value
        try:
            relative_path = path.relative_to(legacy_prefix)
        except ValueError:
            return path_value
        if path.exists():
            return path_value
        checkout_path = root / relative_path
        return str(checkout_path) if checkout_path.exists() else path_value

    for service in services.values():
        if not isinstance(service, dict):
            continue
        build = service.get("build")
        if isinstance(build, dict) and "context" in build:
            build["context"] = normalize(build["context"])
        volumes = service.get("volumes")
        if isinstance(volumes, list):
            for volume in volumes:
                if isinstance(volume, dict) and volume.get("type") == "bind" and "source" in volume:
                    volume["source"] = normalize(volume["source"])


def configure_definition_worker(service: dict[str, Any]) -> None:
    environment = service.setdefault("environment", {})
    for key, value in DEFINITION_BATCH_SETTINGS.items():
        environment.setdefault(key, value)
    if environment["KAFKA_CONSUMER_AUTO_COMMIT"] != "false":
        raise ValueError("Definition workers must commit offsets after their database writes.")
    port = str(environment.get("BIND_PORT", "3301"))
    if not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ValueError("Invalid port on the definition worker.")
    service["healthcheck"] = {
        "test": ["CMD", "curl", "-fsS", "--max-time", "4", f"http://127.0.0.1:{port}/_readiness"],
        "interval": "10s",
        "timeout": "6s",
        "start_period": "60s",
        "retries": 6,
    }


def _apply_service_environment_overrides(services: dict[str, Any], endpoints: dict[str, Any]) -> None:
    overrides = endpoints.get("service_environment_overrides", {})
    if not isinstance(overrides, dict):
        raise ValueError("service_environment_overrides must be a mapping")
    for service_name, values in overrides.items():
        service = services.get(service_name)
        if not isinstance(service, dict):
            raise ValueError(f"service_environment_overrides references unknown service: {service_name}")
        if not isinstance(values, dict):
            raise ValueError(f"environment overrides for {service_name} must be a mapping")
        environment = service.setdefault("environment", {})
        if not isinstance(environment, dict):
            raise ValueError(f"environment for {service_name} must be a mapping")
        for key, value in values.items():
            if not isinstance(key, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]*", key):
                raise ValueError(f"invalid environment variable name in overrides for {service_name}")
            if key == "ENCRYPTION_SALT_KEYS":
                raise ValueError("Configure ENCRYPTION_SALT_KEYS in the shared app environment.")
            if key.removeprefix("SELF_MANAGED_").lower() in CAPACITY_KEYS and key.startswith("SELF_MANAGED_"):
                raise ValueError(f"Use shared resource_limits for {key}.")
            if "realtime_cohort_teams" in endpoints and key.startswith(
                ("PERSON_MERGE_EVENTS_", "REALTIME_COHORT_", "BEHAVIORAL_BACKFILL_", "COHORT_BACKFILL_")
            ):
                raise ValueError(f"Use the shared realtime_cohort_teams configuration for {key}.")
            if endpoints.get("dedicated_cohort_database") and key in {
                "BEHAVIORAL_COHORTS_DATABASE_URL",
                "BEHAVIORAL_COHORTS_READ_DATABASE_URL",
                "COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED",
                "COHORT_MEMBERSHIP_SWEEP_ENABLED",
            }:
                raise ValueError(f"Configure {key} through dedicated_cohort_database.")
            if key in {"SESSION_RECORDING_V2_S3_PREFIX", "SESSION_RECORDING_V2_S3_BUCKET"}:
                raise ValueError(f"{key} must match the replay storage retention rules.")
            if key in {"MULTI_ORG_ENABLED", "SOCIAL_AUTH_GOOGLE_OAUTH2_KEY", "SOCIAL_AUTH_GOOGLE_OAUTH2_SECRET"}:
                raise ValueError(f"Configure {key} through the dedicated deployment settings.")
            if key.startswith("LIVESTREAM_") and (
                service_name == "web" or service_name == "livestream" and key != "LIVESTREAM_PARALLELISM"
            ):
                raise ValueError(f"Configure {key} through the dedicated deployment settings.")
            if service_name.startswith("personhog-") and (
                key.startswith(("ETCD_", "KAFKA_", "FENCING_", "POD_"))
                or key
                in {
                    "GRPC_ADDRESS",
                    "PG_TEST_BEFORE_ACQUIRE",
                    "GLOBAL_SHUTDOWN_TIMEOUT_SECS",
                    "METRICS_PORT",
                    "PERSONHOG_INITIAL_CHANGELOG",
                    "PRIMARY_DATABASE_URL",
                    "DATABASE_URL",
                    "FALLBACK_DATABASE_URL",
                    "OUTPUT_KAFKA_HOSTS",
                }
            ):
                raise ValueError(f"Use the shared deployment settings for {service_name}.{key}.")
            if not isinstance(value, (str, int, float, bool)):
                raise ValueError(f"environment override for {service_name}.{key} must be a scalar")
            environment[key] = str(value).lower() if isinstance(value, bool) else str(value)


def _replace_external_endpoints(service: dict[str, Any], endpoints: dict[str, Any]) -> None:
    environment = service.get("environment")
    if not isinstance(environment, dict):
        return

    postgres_url = _postgres_router_url(str(endpoints["postgres_url"]))
    clickhouse_host = "clickhouse-router"
    redis_url = _redis_router_url(str(endpoints["redis_url"]))
    redis_host = _url_host(redis_url)
    kafka_hosts = str(endpoints["kafka_hosts"])
    temporal_host = "temporal-router:7233"
    etcd_endpoints = str(endpoints["etcd_endpoints"])

    for key in POSTGRES_URL_KEYS - {"DATABASE_URL"}:
        if key in environment:
            environment[key] = _replace_postgres_authority(str(environment[key]), postgres_url)
    if "DATABASE_URL" in environment:
        environment["DATABASE_URL"] = postgres_url
    for key in tuple(environment):
        if key.endswith("_DATABASE_URL") and key in environment and key not in POSTGRES_URL_KEYS:
            environment[key] = _replace_postgres_authority(str(environment[key]), postgres_url)
    if "PGHOST" in environment:
        environment["PGHOST"] = _url_host(postgres_url)
    if "PGPORT" in environment:
        environment["PGPORT"] = str(_url_port(postgres_url, 5432))
    if "PGUSER" in environment:
        environment["PGUSER"] = _url_username(postgres_url) or environment["PGUSER"]
    if "PGPASSWORD" in environment:
        environment["PGPASSWORD"] = _url_password(postgres_url) or environment["PGPASSWORD"]
    if "POSTGRES_SEEDS" in environment:
        environment["POSTGRES_SEEDS"] = _url_host(postgres_url)

    for key in CLICKHOUSE_HOST_KEYS:
        if key in environment:
            environment[key] = clickhouse_host
    for key in environment:
        if key.startswith("CLICKHOUSE_") and key.endswith("_HOST"):
            environment[key] = clickhouse_host
        elif key.startswith("CLICKHOUSE_") and key.endswith("_USER"):
            environment[key] = str(endpoints["clickhouse_user"])
        elif key.startswith("CLICKHOUSE_") and key.endswith("_PASSWORD"):
            environment[key] = str(endpoints["clickhouse_password"])
        elif key.startswith("CLICKHOUSE_") and key.endswith("_SECURE"):
            environment[key] = "false"
    if "CLICKHOUSE_LOGS_CLUSTER_HOST" in environment:
        environment["CLICKHOUSE_LOGS_CLUSTER_USER"] = str(endpoints["clickhouse_user"])
        environment["CLICKHOUSE_LOGS_CLUSTER_PASSWORD"] = str(endpoints["clickhouse_password"])
    if "CLICKHOUSE_USER" in environment:
        environment["CLICKHOUSE_USER"] = str(endpoints["clickhouse_user"])
    if "CLICKHOUSE_PASSWORD" in environment:
        environment["CLICKHOUSE_PASSWORD"] = str(endpoints["clickhouse_password"])
    if "CLICKHOUSE_SECURE" in environment:
        environment["CLICKHOUSE_SECURE"] = "false"
    if "CLICKHOUSE_VERIFY" in environment:
        environment["CLICKHOUSE_VERIFY"] = "true"

    for key in KAFKA_HOST_KEYS:
        if key in environment:
            environment[key] = kafka_hosts

    for key in REDIS_URL_KEYS | {"REDIS_URL"}:
        if key in environment:
            environment[key] = redis_url
    if "FLAGS_REDIS_URL" in environment:
        environment["FLAGS_REDIS_URL"] = _redis_router_url(
            str(endpoints["flags_redis_url"]), "flags-redis-router", 6380
        )
    for key in environment:
        if key in REDIS_HOST_KEYS or key.endswith("_REDIS_HOST"):
            environment[key] = redis_host
        elif key == "REDIS_PORT" or key.endswith("_REDIS_PORT"):
            environment[key] = str(_url_port(redis_url, 6379))
        elif key.endswith("_REDIS_TLS"):
            environment[key] = str(urlsplit(redis_url).scheme == "rediss").lower()
    redis_password = _url_password(redis_url)
    if redis_password is not None:
        for key in tuple(environment):
            if key.endswith("_REDIS_PASSWORD"):
                environment[key] = redis_password
        for key in tuple(environment):
            if key.endswith("_REDIS_HOST"):
                password_key = f"{key.removesuffix('_HOST')}_PASSWORD"
                environment[password_key] = redis_password

    object_storage_endpoint = "http://seaweedfs-router:8333"
    object_storage_access_key = str(endpoints["object_storage_access_key_id"])
    object_storage_secret_key = str(endpoints["object_storage_secret_access_key"])
    session_replay_endpoint = "http://seaweedfs-router:8333"
    session_replay_access_key = str(endpoints["session_replay_access_key_id"])
    session_replay_secret_key = str(endpoints["session_replay_secret_access_key"])
    object_storage_region = str(endpoints["object_storage_region"])
    session_replay_region = str(endpoints["session_replay_region"])
    for key in ("OBJECT_STORAGE_ENDPOINT", "BATCH_EXPORT_OBJECT_STORAGE_ENDPOINT", "AI_BLOB_S3_ENDPOINT"):
        if key in environment:
            environment[key] = object_storage_endpoint
    for key in ("OBJECT_STORAGE_ACCESS_KEY_ID", "AI_BLOB_S3_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"):
        if key in environment:
            environment[key] = object_storage_access_key
    for key in ("OBJECT_STORAGE_SECRET_ACCESS_KEY", "AI_BLOB_S3_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"):
        if key in environment:
            environment[key] = object_storage_secret_key
    if "OBJECT_STORAGE_PUBLIC_ENDPOINT" in environment:
        public = str(endpoints["object_storage_public_endpoint"]).rstrip("/")
        origin = f"https://{endpoints['domain']}"
        environment["OBJECT_STORAGE_PUBLIC_ENDPOINT"] = origin if public == f"{origin}/posthog" else public
    if "OBJECT_STORAGE_REGION" in environment:
        environment["OBJECT_STORAGE_REGION"] = object_storage_region
    if "AI_BLOB_S3_REGION" in environment:
        environment["AI_BLOB_S3_REGION"] = object_storage_region
    for key in ("SESSION_RECORDING_V2_S3_ENDPOINT",):
        if key in environment:
            environment[key] = session_replay_endpoint
    if "SESSION_RECORDING_V2_S3_REGION" in environment:
        environment["SESSION_RECORDING_V2_S3_REGION"] = session_replay_region
    if "SESSION_RECORDING_V2_S3_ACCESS_KEY_ID" in environment:
        environment["SESSION_RECORDING_V2_S3_ACCESS_KEY_ID"] = session_replay_access_key
    if "SESSION_RECORDING_V2_S3_SECRET_ACCESS_KEY" in environment:
        environment["SESSION_RECORDING_V2_S3_SECRET_ACCESS_KEY"] = session_replay_secret_key

    if "CDP_VALKEY_HOST" in environment:
        environment["CDP_VALKEY_HOST"] = "valkey-router"
        environment["CDP_VALKEY_PASSWORD"] = _url_password(str(endpoints["valkey_url"]))
    if "CDP_VALKEY_PORT" in environment:
        environment["CDP_VALKEY_PORT"] = str(endpoints["valkey_port"])

    if "TEMPORAL_HOST" in environment:
        environment["TEMPORAL_HOST"] = "temporal-router"
    for key in ("TEMPORAL_CLI_ADDRESS", "TEMPORAL_ADDRESS"):
        if key in environment:
            environment[key] = temporal_host
    for key in ("ETCD_ENDPOINTS", "ETCD_ADVERTISE_CLIENT_URLS"):
        if key in environment:
            environment[key] = etcd_endpoints


def _configure_ingress(services: dict[str, Any], endpoints: dict[str, Any], ingress_mode: str) -> None:
    proxy = services.get("proxy")
    if not isinstance(proxy, dict):
        raise ValueError("Compose config must contain the proxy service")
    if proxy.get("image") in ("caddy", "caddy:latest"):
        proxy["image"] = CADDY_IMAGE
    environment = proxy.setdefault("environment", {})
    if not isinstance(environment, dict):
        raise ValueError("proxy environment must be a mapping")

    domain = str(endpoints["domain"])
    template = environment.get("CADDYFILE")
    if not isinstance(template, str) or not template.strip():
        raise ValueError("Expected the resolved Compose Caddyfile in the proxy environment.")
    environment["CADDYFILE"] = template.replace(
        "reverse_proxy objectstorage:19000", "reverse_proxy seaweedfs-router:8333"
    )
    cidrs = trusted_networks(endpoints.get("trusted_proxy_cidrs", [])) if ingress_mode == "lb" else []
    if ingress_mode == "lb" and not cidrs:
        raise ValueError("ingress mode lb requires trusted_proxy_cidrs")
    environment["CADDY_TLS_BLOCK"] = ""
    if ingress_mode == "direct":
        environment["CADDY_HOST"] = f"{domain}, http://, https://"
    else:
        environment["CADDY_HOST"] = f"http://{domain}"
        if cidrs:
            environment["CADDY_TLS_BLOCK"] = (
                f"servers {{\n        trusted_proxies static {' '.join(cidrs)}\n        trusted_proxies_strict\n    }}"
            )
        proxy["ports"] = ["80:80"]

    header = "{\n    " + environment["CADDY_TLS_BLOCK"] + "\n}\n" + environment["CADDY_HOST"] + " {"
    if cidrs:
        health_paths = "/_readyz" + (f" {CAPTURE_HEALTH_PATH}" if "compact_cluster" in endpoints else "")
        header += (
            "\n    @outsideIngress {\n"
            f"        not remote_ip {' '.join(cidrs)}\n"
            f"        not path {health_paths}\n"
            "    }\n"
            "    handle @outsideIngress {\n"
            "        respond 403\n"
            "    }"
        )
    header += STABLE_CHUNK_CACHE
    environment["CADDYFILE"], replaced = re.subn(
        r"^\s*\{.*?\n\}\n[^\n]+\{", lambda _: header, environment["CADDYFILE"], count=1, flags=re.DOTALL
    )
    if not replaced:
        raise ValueError("Expected the global options and site block in the Compose Caddyfile.")


def _retain_referenced_volumes(compose_config: dict[str, Any], services: dict[str, Any]) -> None:
    declared = compose_config.get("volumes")
    if not isinstance(declared, dict):
        return
    referenced: set[str] = set()
    for service in services.values():
        if not isinstance(service, dict):
            continue
        for volume in service.get("volumes", []):
            if isinstance(volume, str):
                source = volume.split(":", 1)[0]
            elif isinstance(volume, dict):
                source = volume.get("source", "")
            else:
                continue
            if source in declared:
                referenced.add(source)
    compose_config["volumes"] = {name: value for name, value in declared.items() if name in referenced}


def _remove_compose_mounts(service: dict[str, Any]) -> None:
    volumes = service.get("volumes")
    if not isinstance(volumes, list):
        return
    service["volumes"] = [
        volume
        for volume in volumes
        if not (isinstance(volume, dict) and volume.get("target") == "/compose")
        and not (isinstance(volume, str) and volume.split(":")[-1] == "/compose")
    ]
    if not service["volumes"]:
        service.pop("volumes")


def _url_host(value: str) -> str:
    parsed = urlsplit(value)
    return parsed.hostname or value.split(":", 1)[0]


def _url_port(value: str, default: int) -> int:
    return urlsplit(value).port or default


def _replace_postgres_authority(original: str, configured: str) -> str:
    original_url = urlsplit(original)
    configured_url = urlsplit(configured)
    if not configured_url.scheme or not configured_url.hostname:
        raise ValueError("postgres_url must include a scheme and host")
    return urlunsplit(
        (
            configured_url.scheme,
            configured_url.netloc,
            original_url.path or configured_url.path,
            original_url.query or configured_url.query,
            original_url.fragment,
        )
    )


def _rewrite_initialization_command(service_name: str, service: dict[str, Any], endpoints: dict[str, Any]) -> None:
    if service_name == "kafka-init":
        environment = service.setdefault("environment", {})
        environment["KAFKA_HOSTS"] = str(endpoints["kafka_hosts"])
    elif service_name == "personhog-etcd-init":
        original = service.get("entrypoint", [])
        if len(original) != 5 or original[0] != "etcdctl" or original[2:4] != ["put", "/personhog/config/changelog"]:
            raise ValueError("Expected the PersonHog changelog initializer from the base Compose file.")
        service["entrypoint"] = ["etcdctl", f"--endpoints={endpoints['etcd_endpoints']}", "txn"]
        service.setdefault("environment", {})["PERSONHOG_INITIAL_CHANGELOG"] = original[-1]
    elif service_name == "personhog-tables-ready":
        postgres = urlsplit(str(endpoints["postgres_url"]))
        database = postgres.path.lstrip("/") or "posthog"
        user = postgres.username or "posthog"
        _replace_command_text(service, "-h db -U posthog -d posthog", f"-h postgres-router -U {user} -d {database}")
        environment = service.setdefault("environment", {})
        environment["PGPASSWORD"] = postgres.password or ""


def _replace_command_text(service: dict[str, Any], old: str, new: str) -> None:
    for key in ("command", "entrypoint"):
        value = service.get(key)
        if isinstance(value, str):
            service[key] = value.replace(old, new)
        elif isinstance(value, list):
            service[key] = [item.replace(old, new) if isinstance(item, str) else item for item in value]


def _url_username(value: str) -> str | None:
    username = urlsplit(value).username
    return unquote(username) if username is not None else None


def _url_password(value: str) -> str | None:
    password = urlsplit(value).password
    return unquote(password) if password is not None else None


def _validate_endpoint_values(endpoints: dict[str, Any]) -> None:
    validate_stage_keys(endpoints)
    if endpoints["clickhouse_user"] != "app":
        raise ValueError("clickhouse_user must be app for the self-managed ClickHouse configuration")
    schemes = {
        "postgres_url": {"postgres", "postgresql"},
        "redis_url": {"redis", "rediss"},
        "flags_redis_url": {"redis", "rediss"},
        "valkey_url": {"redis"},
        "object_storage_public_endpoint": {"http", "https"},
    }
    for key, allowed_schemes in schemes.items():
        parsed = urlsplit(str(endpoints[key]))
        if parsed.scheme not in allowed_schemes or not parsed.hostname:
            raise ValueError(f"{key} must be a URL with a host and one of {', '.join(sorted(allowed_schemes))}")
    redis = urlsplit(str(endpoints["redis_url"]))
    flags_redis = urlsplit(str(endpoints["flags_redis_url"]))
    valkey = urlsplit(str(endpoints["valkey_url"]))
    if valkey.username not in (None, "", "default") or not re.fullmatch(
        r"[A-Za-z0-9._~-]+", unquote(valkey.password or "")
    ):
        raise ValueError("valkey_url must have a URL-safe password for the default ACL user")
    if not redis.password:
        raise ValueError("redis_url must include a password for the self-managed Redis service")
    if redis.username not in {None, "", "default"}:
        raise ValueError("redis_url must use Redis's default ACL user for the self-managed service")
    redis_password = unquote(redis.password)
    if not re.fullmatch(r"[A-Za-z0-9._~-]+", redis_password):
        raise ValueError("redis_url must use a URL-safe password for the Redis Sentinel configuration")
    if not flags_redis.password:
        raise ValueError("flags_redis_url must include a password for the self-managed Redis service")
    if flags_redis.username not in {None, "", "default"}:
        raise ValueError("flags_redis_url must use Redis's default ACL user for the self-managed service")
    flags_redis_password = unquote(flags_redis.password)
    if not re.fullmatch(r"[A-Za-z0-9._~-]+", flags_redis_password):
        raise ValueError("flags_redis_url must use a URL-safe password for the Redis Sentinel configuration")
    redis_port = redis.port or (6380 if redis.scheme == "rediss" else 6379)
    flags_redis_port = flags_redis.port or (6380 if flags_redis.scheme == "rediss" else 6379)
    if (redis.hostname.lower(), redis_port) == (flags_redis.hostname.lower(), flags_redis_port):
        raise ValueError("flags_redis_url must use a dedicated Redis endpoint separate from redis_url")
    for endpoint in str(endpoints["etcd_endpoints"]).split(","):
        parsed = urlsplit(endpoint.strip())
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("etcd_endpoints must contain HTTP or HTTPS URLs")
    try:
        port = int(endpoints["valkey_port"])
    except (TypeError, ValueError) as error:
        raise ValueError("valkey_port must be an integer from 1 to 65535") from error
    if not 1 <= port <= 65535:
        raise ValueError("valkey_port must be an integer from 1 to 65535")
    if port != 6381:
        raise ValueError("valkey_port must be 6381 for the self-managed Valkey service")
    placement = endpoint_layout(endpoints)
    if not placement:
        _parse_clickhouse_hosts(str(endpoints["clickhouse_hosts"]))
        _parse_postgres_hosts(str(endpoints["postgres_hosts"]))
        _parse_redis_hosts(str(endpoints["redis_hosts"]))
        _parse_redis_hosts(str(endpoints["flags_redis_hosts"]), expected_port=6380)
        _parse_redis_hosts(str(endpoints["valkey_hosts"]), expected_port=6381)
        _parse_service_hosts(str(endpoints["seaweedfs_hosts"]), expected_port=8333, service_name="seaweedfs")
        _parse_service_hosts(str(endpoints["temporal_hosts"]), expected_port=7233, service_name="temporal")
    domain = str(endpoints["domain"])
    if not is_hostname(domain):
        if not re.fullmatch(r"\[[0-9A-Fa-f:.]+\]", domain):
            raise ValueError("domain must be a hostname or IP address without a scheme, port, path, or credentials")
        ipaddress.IPv6Address(domain[1:-1])
    brokers = [broker.strip() for broker in str(endpoints["kafka_hosts"]).split(",")]
    if any(not broker for broker in brokers):
        raise ValueError("kafka_hosts must be a comma-separated list of brokers")
    broker_hosts = set()
    for broker in brokers:
        if not re.fullmatch(r"[a-zA-Z0-9.-]+:[0-9]{1,5}", broker):
            raise ValueError("kafka_hosts must contain host:port entries")
        host, port = broker.rsplit(":", 1)
        if not host.rstrip(".") or not 1 <= int(port) <= 65535:
            raise ValueError("kafka_hosts must contain host:port entries")
        broker_hosts.add(host.rstrip(".").lower())
    if not placement and (len(broker_hosts) < 3 or len(broker_hosts) != len(brokers)):
        raise ValueError("kafka_hosts must contain at least three unique Kafka brokers for replicated topics")


def _uses_clickhouse(service: dict[str, Any]) -> bool:
    environment = service.get("environment")
    return isinstance(environment, dict) and any(
        key.startswith("CLICKHOUSE_") and key.endswith("_HOST") for key in environment
    )


def _uses_postgres(service: dict[str, Any]) -> bool:
    environment = service.get("environment")
    if isinstance(environment, dict) and (
        "DATABASE_URL" in environment
        or "PGHOST" in environment
        or any(key in environment for key in POSTGRES_URL_KEYS)
        or any(key.endswith("_DATABASE_URL") for key in environment)
    ):
        return True
    command = service.get("entrypoint", service.get("command", []))
    return "postgres-router" in str(command)


def _uses_redis(service: dict[str, Any]) -> bool:
    environment = service.get("environment")
    return isinstance(environment, dict) and any(
        key == "REDIS_URL" or key.endswith("_REDIS_URL") or key.endswith("_REDIS_HOST") for key in environment
    )


def _uses_flags_redis(service: dict[str, Any]) -> bool:
    environment = service.get("environment")
    return isinstance(environment, dict) and "FLAGS_REDIS_URL" in environment


def _uses_valkey(service: dict[str, Any]) -> bool:
    environment = service.get("environment")
    return isinstance(environment, dict) and "CDP_VALKEY_HOST" in environment


def _postgres_router_url(value: str) -> str:
    parsed = urlsplit(value)
    userinfo = parsed.netloc.rsplit("@", 1)[0] if "@" in parsed.netloc else ""
    authority = f"{userinfo}@postgres-router:5432" if userinfo else "postgres-router:5432"
    return urlunsplit((parsed.scheme, authority, parsed.path, parsed.query, parsed.fragment))


def _redis_router_url(value: str, hostname: str = "redis-router", port: int = 6379) -> str:
    parsed = urlsplit(value)
    userinfo = ""
    if parsed.username is not None:
        userinfo = quote(unquote(parsed.username), safe="")
    if parsed.password is not None:
        userinfo += f":{quote(unquote(parsed.password), safe='')}"
    if userinfo:
        userinfo += "@"
    return urlunsplit(("redis", f"{userinfo}{hostname}:{port}", parsed.path or "/", parsed.query, parsed.fragment))


def _parse_postgres_hosts(value: str) -> list[str]:
    return _parse_service_hosts(value, expected_port=5433, service_name="postgres")


def _parse_redis_hosts(value: str, expected_port: int = 6379) -> list[str]:
    service_name = {6379: "redis", 6380: "flags_redis", 6381: "valkey"}[expected_port]
    return _parse_service_hosts(value, expected_port=expected_port, service_name=service_name)


def _parse_clickhouse_hosts(value: str) -> list[str]:
    hosts = [host.strip() for host in value.split(",")]
    normalized = []
    for host in hosts:
        parsed = urlsplit(f"//{host}")
        try:
            port = parsed.port
        except ValueError as error:
            raise ValueError("clickhouse_hosts must contain host:port entries") from error
        if not parsed.hostname or port is None or parsed.path or parsed.username or parsed.password:
            raise ValueError("clickhouse_hosts must contain host:port entries")
        if parsed.query or parsed.fragment or not re.fullmatch(r"[a-zA-Z0-9.-]+:[0-9]+", host) or port == 0:
            raise ValueError("clickhouse_hosts must contain host:port entries")
        normalized.append((parsed.hostname.lower(), port))
    unique_hosts = {host.rstrip(".") for host, _ in normalized}
    if "" in unique_hosts or len(unique_hosts) < 3 or len(unique_hosts) != len(hosts):
        raise ValueError("clickhouse_hosts must contain at least three unique ClickHouse nodes")
    return hosts


def _render_clickhouse_router_config(value: str, *, compact: bool = False) -> str:
    hosts = value.split(",") if compact else _parse_clickhouse_hosts(value)
    lines = [
        "global",
        "    maxconn 4096",
        "",
        "defaults",
        "    mode tcp",
        "    timeout connect 5s",
        "    timeout client 10m",
        "    timeout server 10m",
        "    timeout check 3s",
        "    retries 2",
        "    option redispatch",
    ]
    lines.extend(
        [
            "",
            "frontend readiness",
            "    bind 127.0.0.1:8404",
            "    mode http",
            "    http-request return status 200 if { nbsrv(clickhouse_native) gt 0 } { nbsrv(clickhouse_http) gt 0 }",
            "    http-request return status 503",
        ]
    )
    for name, port in (("native", 9000), ("http", 8123)):
        lines.extend(["", f"listen clickhouse_{name}", f"    bind :{port}", "    balance leastconn"])
        if port == 8123:
            lines.extend(["    option httpchk GET /ping", "    http-check expect status 200"])
        else:
            lines.append("    option tcp-check")
        for index, host in enumerate(hosts, 1):
            target = host if port == 9000 else f"{host.rsplit(':', 1)[0]}:8123"
            lines.append(f"    server ch{index} {target} check inter 2s fall 3 rise 2 init-state fully-down")
    return "\n".join(lines) + "\n"


def _render_postgres_router_config(value: str, *, compact: bool = False) -> str:
    return postgres_router(value.split(",") if compact else _parse_postgres_hosts(value), local=False)


def _render_redis_router_config(
    hosts_value: str, redis_url: str, redis_port: int = 6379, *, compact: bool = False
) -> str:
    hosts = hosts_value.split(",") if compact else _parse_redis_hosts(hosts_value, expected_port=redis_port)
    password = _url_password(redis_url)
    username = _url_username(redis_url) or None
    auth_parts = []
    if username is not None:
        auth_parts.append(username.encode())
    if password is not None:
        auth_parts.append(password.encode())
    checks = ""
    if auth_parts:
        auth_command = [b"AUTH", *auth_parts]
        auth_payload = (
            b"*"
            + str(len(auth_command)).encode()
            + b"\r\n"
            + b"".join(b"$" + str(len(part)).encode() + b"\r\n" + part + b"\r\n" for part in auth_command)
        )
        checks = f"    tcp-check send-binary {auth_payload.hex()}\n    tcp-check expect string +OK\n"
    replica_check = "" if compact else "    tcp-check expect rstring min_slaves_good_slaves:[1-9]\n"
    info_payload = b"*2\r\n$4\r\nINFO\r\n$11\r\nreplication\r\n"
    server_lines = "\n".join(
        f"    server redis{index} {host} check inter 1s fastinter 250ms fall 2 rise 2 init-state fully-down on-marked-down shutdown-sessions"
        for index, host in enumerate(hosts, start=1)
    )
    return (
        "global\n    maxconn 4096\n    tune.lua.bool-sample-conversion normal\n"
        "    lua-load /usr/local/etc/haproxy/election.lua\n\n"
        "defaults\n    mode tcp\n    timeout connect 5s\n    timeout check 1s\n    timeout client 30m\n    timeout server 30m\n\n"
        f"{router_readiness('redis_primary_nodes')}"
        f"frontend redis_primary\n    bind :{redis_port}\n"
        f"{primary_gate('redis_primary_nodes', wait_for_election=len(hosts) > 1)}"
        "backend redis_primary_nodes\n    balance first\n    option tcp-check\n"
        f"{checks}    tcp-check send-binary {info_payload.hex()}\n"
        "    tcp-check expect string role:master\n"
        f"{replica_check}"
        f"{server_lines}\n"
    )


def _render_seaweedfs_router_config(hosts_value: str, *, compact: bool = False) -> str:
    hosts = (
        hosts_value.split(",")
        if compact
        else _parse_service_hosts(hosts_value, expected_port=8333, service_name="seaweedfs")
    )
    servers = "\n".join(
        f"    server seaweedfs{index} {host} check inter 2s fall 3 rise 2" for index, host in enumerate(hosts, start=1)
    )
    return (
        "global\n    maxconn 4096\n\n"
        "defaults\n    mode tcp\n    timeout connect 5s\n    timeout client 1m\n    timeout server 1m\n\n"
        "frontend seaweedfs_s3\n    bind :8333\n    default_backend seaweedfs_nodes\n\n"
        "backend seaweedfs_nodes\n    balance leastconn\n    option tcp-check\n"
        f"{servers}\n"
    )


def _workflow_health_request() -> bytes:
    # HAProxy's TCP checks can match the binary gRPC SERVING reply. Encode one HTTP/2 request on stream 1.
    def frame(kind: int, flags: int, stream: int, payload: bytes) -> bytes:
        return len(payload).to_bytes(3, "big") + bytes([kind, flags]) + stream.to_bytes(4, "big") + payload

    def literal(value: bytes) -> bytes:
        return bytes([len(value)]) + value

    # HPACK static indexes 3 and 6 select POST over HTTP, 4 and 1 name :path and :authority.
    headers = (
        b"\x83\x86\x04"
        + literal(b"/grpc.health.v1.Health/Check")
        + b"\x01"
        + literal(b"temporal")
        + b"\x00"
        + literal(b"content-type")
        + literal(b"application/grpc")
        + b"\x00"
        + literal(b"te")
        + literal(b"trailers")
    )
    request = b"\x0a" + literal(b"temporal.api.workflowservice.v1.WorkflowService")
    message = b"\x00" + len(request).to_bytes(4, "big") + request
    return b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + frame(4, 0, 0, b"") + frame(1, 4, 1, headers) + frame(0, 1, 1, message)


def _render_temporal_router_config(hosts_value: str, *, compact: bool = False) -> str:
    hosts = (
        hosts_value.split(",")
        if compact
        else _parse_service_hosts(hosts_value, expected_port=7233, service_name="temporal")
    )
    servers = "\n".join(
        f"    server temporal{index} {host} check inter 1s fall 2 rise 2 init-state fully-down on-marked-down shutdown-sessions"
        for index, host in enumerate(hosts, start=1)
    )
    return (
        "global\n    maxconn 4096\n\n"
        "defaults\n    mode tcp\n    timeout connect 2s\n    timeout check 2s\n    timeout client 2m\n    timeout server 2m\n\n"
        f"{router_readiness('temporal_nodes', single_primary=False)}"
        "frontend temporal_grpc\n    bind :7233\n    default_backend temporal_nodes\n\n"
        "backend temporal_nodes\n    balance leastconn\n    option redispatch 1\n    retries 3\n"
        "    option tcp-check\n    tcp-check connect\n"
        f"    tcp-check send-binary {_workflow_health_request().hex()}\n"
        "    tcp-check expect binary 00000000020801\n"
        f"{servers}\n"
    )


def _parse_service_hosts(value: str, expected_port: int, service_name: str) -> list[str]:
    hosts = [host.strip() for host in value.split(",")]
    if len(hosts) != 3 or len(set(hosts)) != 3:
        raise ValueError(f"{service_name}_hosts must contain exactly three unique data nodes")
    for host in hosts:
        address, separator, port = host.rpartition(":")
        if not separator or port != str(expected_port):
            raise ValueError(f"{service_name}_hosts must contain data-node host:{expected_port} entries")
        if not _valid_node_address(address):
            kind = "PostgreSQL " if service_name == "postgres" else ""
            raise ValueError(f"{service_name}_hosts must use private {kind}data-node IPs")
    return hosts


def _uses_object_storage(service: dict[str, Any]) -> bool:
    environment = service.get("environment")
    if not isinstance(environment, dict):
        return False
    return any(
        "S3_ENDPOINT" in key or key in {"OBJECT_STORAGE_ENDPOINT", "BATCH_EXPORT_OBJECT_STORAGE_ENDPOINT"}
        for key in environment
    )


def _uses_temporal(service: dict[str, Any]) -> bool:
    environment = service.get("environment")
    return isinstance(environment, dict) and any(
        key in environment for key in {"TEMPORAL_HOST", "TEMPORAL_ADDRESS", "TEMPORAL_CLI_ADDRESS"}
    )


def _configure_private_ai(
    services: dict[str, Any], config: dict[str, str], build_context: str, *, token: str | None = None
) -> None:
    validate_ai_config(config)
    token = token or secrets.token_hex(32)
    extra_credentials = {
        f"{provider.upper()}_PROVIDER_KEY": config[f"{provider}_api_key"]
        for provider in AI_PROVIDERS
        if f"{provider}_api_key" in config
    }
    if token in (config["api_key"], *extra_credentials.values()):
        raise ValueError("Use different credentials for the local AI gateway and the model provider.")
    services["private-ai"] = {
        "image": "private-posthog-ai-gateway:local",
        "pull_policy": "never",
        "build": {"context": str(Path(build_context).resolve() / "docker/private-ai")},
        "restart": "unless-stopped",
        "healthcheck": {
            "test": ["CMD", "/gateway", "--healthcheck"],
            "interval": "15s",
            "timeout": "4s",
            "retries": 3,
            "start_period": "5s",
        },
        "security_opt": ["no-new-privileges"],
        "read_only": True,
        "cap_drop": ["ALL"],
        "environment": {
            "PROVIDER": config["provider"],
            "MODEL": config["model"],
            "PROVIDER_KEY": config["api_key"],
            **extra_credentials,
            "SELF_MANAGED_AI_ROUTES": config.get("routes", ""),
            **({"THINKING_MODE": config["thinking"]} if "thinking" in config else {}),
            "GATEWAY_TOKEN": token,
        },
    }
    for name in ("web", "worker", "temporal-django-worker"):
        if name in services:
            services[name].setdefault("environment", {}).update(
                AI_GATEWAY_URL="http://private-ai:8080/v1",
                AI_GATEWAY_API_KEY=token,
                SELF_MANAGED_AI_PROVIDER=config["provider"],
                SELF_MANAGED_AI_MODEL=config["model"],
                SELF_MANAGED_AI_ROUTES=config.get("routes", ""),
            )

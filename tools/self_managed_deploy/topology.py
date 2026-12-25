from typing import Any

from tools.self_managed_deploy.compact import INFRA_SERVICES, compact_layout, kafka_service
from tools.self_managed_deploy.data_services import clickhouse_shards
from tools.self_managed_deploy.env_config import cluster_app_addresses
from tools.self_managed_deploy.ingress import (
    CAPTURE_HEALTH_PATH,
    EVENT_EXCLUSIONS,
    EVENT_PATHS,
    INGRESS_MODES,
    ORIGIN_HEALTH_PATH,
    WEB_HEALTH_PATH,
)
from tools.self_managed_deploy.kraft import KRAFT_SERVICES, apache_kafka

CLICKHOUSE_NODE_SERVICES = ("clickhouse", "clickhouse-stage-router")
DATA_NODE_COMPOSE_SERVICES = [
    *CLICKHOUSE_NODE_SERVICES,
    "etcd",
    "zookeeper",
    "redpanda",
    "postgresql",
    "redis",
    "redis-sentinel",
    "flags-redis",
    "flags-redis-sentinel",
    "valkey",
    "valkey-sentinel",
    "seaweedfs-postgres-router",
    "seaweedfs",
    "temporal",
]
DATA_NODE_PROFILES = ["temporal"]
DATA_NODE_INIT_SERVICES = ["temporal-schema-setup", "temporal-namespace-setup"]
UNCONFIGURED_DATA_SERVICES: list[str] = []

APPLICATION_SERVICE_GROUPS = {
    "web_and_edge": [
        "proxy",
        "web",
        "capture",
        "browserless",
        "clickhouse-router",
        "postgres-router",
        "redis-router",
        "flags-redis-router",
        "valkey-router",
        "seaweedfs-router",
        "temporal-router",
        "etcd-router",
    ],
    "event_ingestion": [
        "capture-ai",
        "capture-logs",
        "ingestion-error-tracking",
        "ingestion-ai",
        "ingestion-analytics-historical-consumer",
        "ingestion-analytics-main-consumer",
        "ingestion-analytics-overflow-consumer",
        "ingestion-analytics-processor",
        "ingestion-clientwarnings-consumer",
        "ingestion-clientwarnings-processor",
        "ingestion-heatmaps-consumer",
        "ingestion-heatmaps-processor",
        "ingestion-logs",
        "ingestion-metrics",
        "ingestion-sessionreplay",
        "ingestion-traces",
        "plugins",
    ],
    "personhog": [
        "personhog-changelog-relay",
        "personhog-identity",
        "personhog-leader",
        "personhog-publisher",
        "personhog-replica",
        "personhog-router",
        "personhog-router-leader",
        "personhog-writer",
    ],
    "workers_and_products": [
        "cymbal",
        "cymbal-resolution",
        "feature-flags",
        "hypercache-server",
        "livestream",
        "property-defs-ai",
        "property-defs-rs",
        "recording-api",
        "replay-capture",
        "worker",
        "temporal-django-worker",
    ],
    "dedicated_consumers": ["flags-cache-builder"],
    "scheduler": ["celery-beat"],
}


UNFINISHED_WORK = [
    "Run the load balancer checks against both private application addresses and test loss of an entire host.",
    "Measure replica lag, data loss during promotion and recovery time under the target workload for each state service.",
    "Confirm cross-zone object placement, persistent storage capacity and recovery after losing a data host.",
    "Validate a coordinated backup and isolated restore. Document the resulting recovery point and recovery time.",
    "Connect container, service and infrastructure telemetry to alerts and verify delivery during a fault.",
]


def data_roles(*, kraft: bool) -> list[str]:
    if not kraft:
        return list(DATA_NODE_COMPOSE_SERVICES)
    return [name for name in DATA_NODE_COMPOSE_SERVICES if name != "redpanda"] + list(KRAFT_SERVICES)


def _clb_paths(patterns: tuple[str, ...]) -> list[str]:
    return [path.removesuffix("*") if path.endswith("/*") else "=" + path for path in patterns]


def render_topology_plan(ingress_mode: str, cluster: dict[str, Any] | None = None) -> dict[str, Any]:
    if ingress_mode not in INGRESS_MODES:
        raise ValueError("ingress_mode must be direct, lb or lb-source")

    kraft = apache_kafka(cluster or {})
    data_nodes = [
        {
            "name": f"data-{index}",
            "role": "data",
            "services": data_roles(kraft=kraft),
            "profiles": list(DATA_NODE_PROFILES),
            "init_services": list(DATA_NODE_INIT_SERVICES) if index == 1 else [],
            "unconfigured_services": list(UNCONFIGURED_DATA_SERVICES),
        }
        for index in range(1, 4)
    ]
    app_nodes = [
        {
            "name": f"app-{index}",
            "role": "application",
            "services": {group: list(services) for group, services in APPLICATION_SERVICE_GROUPS.items()},
        }
        for index in range(1, 3)
    ]
    if ingress_mode != "direct":
        for app in app_nodes:
            app["services"]["web_and_edge"].append("capture-standby")
    layout = compact_layout(cluster or {})
    if layout:
        if ingress_mode == "direct":
            raise ValueError("Compact deployments require lb or lb-source ingress.")
        for app in app_nodes:
            app["address"] = layout.apps[app["name"]]
            app["services"]["coordination"] = ["etcd", "zookeeper"]
            app["services"]["workers_and_products"].extend(
                ["replay-renderer", "workflow-subscription-matcher", "snuffle"]
            )
        kafka_services = [
            kafka_service(role, node["id"]) for node in layout.kafka_nodes for role in ("controller", "broker")
        ]
        data_nodes = [
            {
                "name": "infra",
                "role": "infrastructure",
                "address": layout.infra,
                "services": list(INFRA_SERVICES),
                "profiles": list(DATA_NODE_PROFILES),
                "init_services": list(DATA_NODE_INIT_SERVICES),
            },
            {
                "name": "kafka",
                "role": "kafka",
                "address": layout.kafka,
                "services": [*kafka_services, "kafka-client"],
                "profiles": [],
                "init_services": [],
            },
        ]
        for number, group in enumerate(layout.shards, 1):
            for index, host in enumerate(group):
                data_nodes.append(
                    {
                        "name": host["name"],
                        "address": host["address"],
                        "role": "clickhouse",
                        "services": list(CLICKHOUSE_NODE_SERVICES),
                        "profiles": [],
                        "init_services": [],
                        "clickhouse_shard": f"{number:02}",
                        "preferred_for": "reads-and-writes"
                        if len(group) == 1
                        else ("writes" if index == 0 else "reads"),
                    }
                )
    elif cluster is not None:
        addresses = cluster_app_addresses(cluster)
        for app in app_nodes:
            app["address"] = addresses[app["name"]]
        for shard_number, group in enumerate(clickhouse_shards(cluster), start=1):
            for index, host in enumerate(group):
                if shard_number == 1:
                    node = data_nodes[index]
                else:
                    node = {
                        "role": "clickhouse",
                        "services": list(CLICKHOUSE_NODE_SERVICES),
                        "profiles": [],
                        "init_services": [],
                        "unconfigured_services": [],
                    }
                    data_nodes.append(node)
                node.update(
                    name=host["name"],
                    address=host["address"],
                    clickhouse_shard=f"{shard_number:02}",
                    preferred_for="writes" if index == 0 else "reads",
                )
    ingress = {
        "mode": ingress_mode,
        "target_ports": [80] if ingress_mode != "direct" else [80, 443],
        "availability_note": (
            "Direct mode points DNS at application hosts. DNS records alone do not provide health checks or automatic "
            "failover when a host becomes unavailable."
            if ingress_mode == "direct"
            else "An external load balancer must health-check both application hosts and send traffic only to healthy hosts."
        ),
    }
    if ingress_mode != "direct":
        ingress["client_ip"] = "socket peer" if ingress_mode == "lb-source" else "trusted X-Forwarded-For"
        ingress["placement"] = "external load balancer, or a separately operated redundant load balancer pair"
        ingress["health_check"] = {
            "protocol": "HTTP",
            "port": 80,
            "path": ORIGIN_HEALTH_PATH,
            "expected_status": 200,
        }

    firewall = {
        "application_ingress": {
            "source": "load balancer" if ingress_mode != "direct" else "public clients",
            "destination": "app hosts",
            "protocol": "TCP",
            "ports": ingress["target_ports"],
        },
        "application_peers": {
            "source": "app hosts",
            "destination": "app hosts",
            "protocol": "TCP",
            "ports": [50053],
        },
        "application_to_data": {
            "source": "app hosts",
            "destination": "data hosts",
            "protocol": "TCP",
            "ports": [2379, 5433, 6379, 6380, 6381, 7233, 8008, 8123, 8333, 9000, 9092],
        },
        "data_node_mesh": {
            "source": "data hosts",
            "destination": "data hosts",
            "protocol": "TCP",
            "ports": [
                2181,
                2379,
                2380,
                2888,
                3888,
                5433,
                6379,
                6380,
                6381,
                6933,
                6934,
                6935,
                6939,
                7233,
                7234,
                7235,
                7243,
                8008,
                8084,
                8123,
                8333,
                8888,
                9000,
                9009,
                9092,
                *([9093] if kraft else []),
                9333,
                18084,
                18333,
                18888,
                19333,
                26379,
                26380,
                26381,
                *([] if kraft else [33145]),
            ],
        },
    }
    if ingress_mode != "direct":
        firewall["public_to_load_balancer"] = {
            "source": "public clients",
            "destination": "load balancer",
            "protocol": "TCP",
            "ports": [443],
            "optional_ports": [80],
        }

    if layout:
        ingress["health_check"]["method"] = "GET"
        ingress["capture_health_check"] = {**ingress["health_check"], "path": CAPTURE_HEALTH_PATH}
        ingress["routing"] = {
            "capture_paths": list(EVENT_PATHS),
            "web_overrides": list(EVENT_EXCLUSIONS),
            "tencent_clb_paths": {
                "capture": _clb_paths(EVENT_PATHS),
                "web": [*_clb_paths(EVENT_EXCLUSIONS), "/"],
            },
            "default": "web",
            "targets_per_pool": [f"{ip}:80" for ip in layout.apps.values()],
            "maintenance": "Drain the same host from both pools and verify its peer before stopping services.",
        }
        ingress["health_check"]["path"] = WEB_HEALTH_PATH
        del firewall["application_to_data"], firewall["data_node_mesh"]
        for label, source, target, ports in [
            ("coordination", "app hosts and infra", "app hosts and infra", [2181, 2379, 2380, 2888, 3888]),
            ("clickhouse_coordination", "ClickHouse", "app hosts and infra", [2181]),
            ("application_to_infra", "app hosts", "infra", [5433, 6379, 6380, 6381, 7233, 8008, 8333]),
            ("clickhouse_stage", "ClickHouse", "infra", [8333]),
            ("application_to_clickhouse", "app hosts", "ClickHouse", [8123, 9000]),
            ("replication", "ClickHouse", "ClickHouse", [9000, 9009]),
            ("brokers", "app hosts and ClickHouse", "kafka", [node["broker_port"] for node in layout.kafka_nodes]),
        ]:
            firewall[label] = {"source": source, "destination": target, "protocol": "TCP", "ports": ports}
    return {
        "status": "logical-plan-only",
        **(
            {
                "layout": "compact",
                "single_points_of_failure": [
                    "infra",
                    "kafka",
                    *[group[0]["name"] for group in layout.shards if len(group) == 1],
                ],
                "storage_roots": layout.roots,
                "kafka": {
                    "brokers": layout.brokers,
                    "controllers": layout.brokers,
                    "hosts": 1,
                    "minimum_in_sync_replicas": min(layout.brokers, 2),
                    "event_partitions": layout.partitions,
                },
                "clickhouse": {
                    "shards": len(layout.shards),
                    "replicas_per_shard": len(layout.shards[0]),
                    "write_ack": layout.write_ack,
                },
            }
            if layout
            else {}
        ),
        "source": "PostHog Hobby Compose service inventory",
        "ingress": ingress,
        "firewall": firewall,
        "nodes": [*app_nodes, *data_nodes],
        "data_node_compose_services": sorted({name for node in data_nodes for name in node["services"]})
        if layout
        else data_roles(kraft=kraft),
        "data_node_profiles": list(DATA_NODE_PROFILES),
        "data_node_init_services": list(DATA_NODE_INIT_SERVICES),
        "scheduler": {
            "candidates": ["app-1", "app-2"],
            "failover": "RedBeat shared Redis lock",
        },
        "capacity": "Measure your ingestion and query load before choosing production sizes.",
        "unfinished_work": list(UNFINISHED_WORK),
        "deployment_ready": False,
    }

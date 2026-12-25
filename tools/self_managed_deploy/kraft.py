"""Apache Kafka with independent KRaft controller and broker processes on each data host."""

import re
import base64
import secrets
from typing import Any

from tools.self_managed_deploy.compact import compact_layout, kafka_service

KAFKA_IMAGE = "apache/kafka:4.3.2"
KRAFT_SERVICES = ("kafka-controller", "kafka-broker", "kafka-client")
CONFIG = "/opt/kafka/config/posthog.properties"
DATA = "/var/lib/kafka/data"

# Formatting is an explicit first-install action. Restarting with a missing mount must never
# bootstrap another metadata quorum. A nonempty directory without valid metadata needs recovery.
START = """
set -euo pipefail
cd /var/lib/kafka/data
if [[ "$1" == format && ! -e meta.properties ]]; then
    if [[ -n "$(find . -mindepth 1 -print -quit)" ]]; then
        echo "Kafka storage is not empty. Check the volume and recover its metadata." >&2
        exit 1
    fi
    args=(--no-initial-controllers)
    if [[ -n "$INITIAL_CONTROLLERS" ]]; then
        args=(--initial-controllers "$INITIAL_CONTROLLERS")
    fi
    /opt/kafka/bin/kafka-storage.sh format --config "$CONFIG_FILE" --cluster-id="$CLUSTER_ID" "${args[@]}"
fi
if ! grep -Fxq "cluster.id=$CLUSTER_ID" meta.properties ||
   ! grep -Fxq "node.id=$NODE_ID" meta.properties ||
   { [[ -n "$DIRECTORY_ID" ]] && ! grep -Fxq "directory.id=$DIRECTORY_ID" meta.properties; }; then
    echo "Kafka metadata is absent or does not match this node. Check the volume and the cluster configuration." >&2
    exit 1
fi
case "$1" in
    format) echo "Verified storage for Kafka node $NODE_ID" ;;
    start) exec /opt/kafka/bin/kafka-server-start.sh "$CONFIG_FILE" ;;
    *) exit 2 ;;
esac
""".replace("$", "$$")


def apache_kafka(cluster: dict[str, Any]) -> bool:
    backend = cluster.get("kafka_backend", "redpanda")
    if backend not in ("redpanda", "apache"):
        raise ValueError("kafka_backend must be redpanda or apache.")
    if backend == "apache" and "kafka_preallocation_mib" in cluster:
        raise ValueError("kafka_preallocation_mib only applies to Redpanda.")
    return backend == "apache"


def broker_nodes(cluster: dict[str, Any]) -> list[dict[str, Any]]:
    layout = compact_layout(cluster)
    return layout.kafka_nodes if layout else cluster["nodes"]


def new_identity(cluster: dict[str, Any]) -> dict[str, Any]:
    return {
        "cluster_id": secrets.token_urlsafe(16),
        "directory_ids": {node["name"]: secrets.token_urlsafe(16) for node in broker_nodes(cluster)},
    }


def validate_identity(cluster: dict[str, Any], endpoints: dict[str, Any]) -> None:
    if not apache_kafka(cluster):
        if "kafka_kraft" in endpoints:
            raise ValueError("This endpoints file belongs to Apache Kafka. Check kafka_backend.")
        return
    identity = endpoints.get("kafka_kraft")
    if not isinstance(identity, dict) or not isinstance(identity.get("directory_ids"), dict):
        raise ValueError("Generate the Kafka cluster and directory IDs once with init-config.")
    directories = identity["directory_ids"]
    if set(directories) != {node["name"] for node in broker_nodes(cluster)}:
        raise ValueError("Expected one controller directory ID per Kafka host.")
    ids = [identity.get("cluster_id"), *directories.values()]
    for value in ids:
        if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{21}[AQgw]", value):
            raise ValueError("Expected unpadded base64url Kafka UUIDs.")
        if int.from_bytes(base64.urlsafe_b64decode(value + "=="), "big") < 2:
            raise ValueError("Reserved Kafka UUID.")
    if len(set(ids)) != len(ids):
        raise ValueError("Kafka cluster and controller directory IDs must be unique.")


def configure_kraft(
    result: dict[str, Any],
    nodes: list[dict[str, Any]],
    local_node: dict[str, Any],
    identity: dict[str, Any],
    retention_ms: int,
    *,
    client_image: str | None = None,
) -> None:
    services = result["services"]
    dedicated = client_image is not None
    if client_image is None:
        client_image = services.pop("redpanda")["image"]
        del result["volumes"]["redpanda-data"]
    hosts = ",".join(f"{node['address']}:{node.get('controller_port', 9093)}" for node in nodes)
    directory_ids = identity["directory_ids"]
    voters = ",".join(
        f"{1000 + node['id']}@{node['address']}:{node.get('controller_port', 9093)}:{directory_ids[node['name']]}"
        for node in nodes
    )
    address = local_node["address"]
    for role in ("controller", "broker"):
        name = kafka_service(role, local_node["id"] if dedicated else 1)
        controller = role == "controller"
        node_id = local_node["id"] + (1000 if controller else 0)
        port = local_node.get(f"{role}_port", 9093 if controller else 9092)
        props = {
            "node.id": node_id,
            "process.roles": role,
            "controller.quorum.bootstrap.servers": hosts,
            "controller.listener.names": "CONTROLLER",
            "inter.broker.listener.name": "BROKER",
            "listeners": f"{role.upper()}://{address}:{port}",
            "listener.security.protocol.map": "BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "log.dirs": DATA,
            "default.replication.factor": len(nodes),
            "min.insync.replicas": min(len(nodes), 2),
            "unclean.leader.election.enable": "false",
            "offsets.topic.replication.factor": len(nodes),
            "transaction.state.log.replication.factor": len(nodes),
            "transaction.state.log.min.isr": min(len(nodes), 2),
            "log.retention.ms": retention_ms,
            "num.partitions": 1,
        }
        if not controller:
            props["advertised.listeners"] = props["listeners"]
            props["log.roll.ms"] = min(3600000, retention_ms)
        result["configs"][name] = {"content": "".join(f"{key}={value}\n" for key, value in props.items())}
        result["volumes"][name + "-data"] = {}
        services[name] = {
            "image": KAFKA_IMAGE,
            "network_mode": "host",
            "restart": "unless-stopped",
            "stop_grace_period": "90s",
            "entrypoint": ["/bin/bash", "-c", START, "kafka"],
            "command": ["start"],
            "environment": {
                "CLUSTER_ID": identity["cluster_id"],
                "NODE_ID": str(node_id),
                "CONFIG_FILE": CONFIG,
                "DIRECTORY_ID": directory_ids[local_node["name"]] if controller else "",
                "INITIAL_CONTROLLERS": voters if controller else "",
                "KAFKA_HEAP_OPTS": "-Xms256m -Xmx1g" if controller else "-Xms512m -Xmx2g",
            },
            "volumes": [f"{name}-data:{DATA}"],
            "configs": [{"source": name, "target": CONFIG}],
            "healthcheck": {
                "test": ["CMD", "/bin/bash", "-ec", f"exec 3<>/dev/tcp/{address}/{port}"],
                "interval": "10s",
                "timeout": "5s",
                "start_period": "45s",
                "retries": 6,
            },
        }
        if dedicated:
            services[name].update(mem_limit="1536m" if controller else "3g", cpus=1.0 if controller else 2.0)
            if not controller:
                # Compose stops dependents first. Keep the quorum alive while brokers finish controlled shutdown.
                services[name]["depends_on"] = {
                    kafka_service("controller", node["id"]): {"condition": "service_started"} for node in nodes
                }
    services["kafka-client"] = {
        "image": client_image,
        "entrypoint": ["sleep", "infinity"],
        **({"init": True} if dedicated else {}),
        "network_mode": "host",
        "restart": "unless-stopped",
        "read_only": True,
        "healthcheck": {
            "test": [
                "CMD",
                "rpk",
                "-X",
                "brokers=" + result["x-posthog-endpoints"]["kafka_hosts"],
                "cluster",
                "info",
                "-b",
            ],
            "interval": "20s",
            "timeout": "10s",
            "start_period": "60s",
            "retries": 4,
        },
    }

"""Render two isolated three-replica shards and three Kafka brokers on one test host."""

import os
import json
import secrets
import argparse
import ipaddress
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.cluster_probe import Lab
from tools.self_managed_deploy.compose_config import bound_container_logs, pin_inline_configs
from tools.self_managed_deploy.data_services import (
    DATA_IMAGES,
    REPOSITORY_ROOT,
    clickhouse_shards,
    render_data_node_compose,
)
from tools.self_managed_deploy.env_config import generate_oidc_key, write_endpoints
from tools.self_managed_deploy.kraft import KRAFT_SERVICES, apache_kafka
from tools.self_managed_deploy.renderer import (
    _configure_migration_credentials,
    _render_clickhouse_router_config,
    clickhouse_layout_environment,
)
from tools.self_managed_deploy.topology import CLICKHOUSE_NODE_SERVICES, data_roles

DEFAULT_SUBNET = "172.27.241.0/24"


def lab_cluster(cidr: str) -> dict[str, Any]:
    network = ipaddress.ip_network(cidr)
    if (
        not isinstance(network, ipaddress.IPv4Network)
        or not network.is_private
        or network.is_loopback
        or network.is_link_local
        or network.prefixlen != 24
    ):
        raise ValueError("Choose a dedicated private IPv4 /24 network.")
    nodes = [{"name": f"node-{i}", "address": str(network[10 + i]), "id": i} for i in range(1, 7)]
    return {
        "client_cidrs": [str(network)],
        "app_addresses": {"app-1": str(network[220]), "app-2": str(network[221])},
        "nodes": nodes[:3],
        "additional_clickhouse_shards": [nodes[3:]],
        "kafka_retention_ms": 3600000,
        "seaweedfs_volume_size_mb": 1024,
    }


def lab_router_addresses(endpoints: dict[str, Any]) -> dict[str, str]:
    subnet = ipaddress.ip_network(f"{endpoints['app_addresses']['app-1']}/24", strict=False)
    return {"app-1": str(subnet[222]), "app-2": str(subnet[223])}


def lab_compose(cluster: dict[str, Any], endpoints: dict[str, Any], *, with_state: bool = False) -> dict[str, Any]:
    services: dict[str, Any] = {}
    messaging = KRAFT_SERVICES if apache_kafka(cluster) else ("redpanda",)
    volumes: dict[str, Any] = {}
    configs: dict[str, Any] = {}
    if "clickhouse_snuffle_password" in endpoints or endpoints.get("realtime_cohort_mode", "stream") != "stream":
        # The lab routers connect from their own IPs. On separate hosts Docker uses the app server's VPC address.
        endpoints = {**endpoints, "app_addresses": lab_router_addresses(endpoints)}
    for group in clickhouse_shards(cluster):
        for node in group:
            name = node["name"]
            rendered = render_data_node_compose(cluster, name, endpoints)
            services[name] = {
                "image": "redis:7.2-alpine",
                "hostname": name,
                "entrypoint": ["sleep", "2147483647"],
                "networks": {"default": {"ipv4_address": node["address"]}},
            }
            roles = rendered["services"] if with_state else ("zookeeper", *messaging, "clickhouse")
            for role in roles:
                if role not in rendered["services"]:
                    continue
                service = rendered["services"][role]
                service.update(network_mode=f"service:{name}", restart="no")
                if "depends_on" in service:
                    service["depends_on"] = {
                        f"{target}-{node['id']}": condition for target, condition in service["depends_on"].items()
                    }
                for mount in service.get("configs", []):
                    source = mount["source"]
                    mount["source"] = f"{name}-{source}"
                    configs[mount["source"]] = rendered["configs"][source]
                for index, volume in enumerate(service.get("volumes", [])):
                    if isinstance(volume, str):
                        source, target = volume.split(":", 1)
                        if source not in rendered["volumes"]:
                            raise ValueError("Expected a lab-scoped named volume.")
                        if source == "clickhouse-data":
                            source = "clickhouse-storage"
                        volumes[f"{name}-{source}"] = {}
                        service["volumes"][index] = f"{name}-{source}:{target}"
                if role == "redpanda":
                    service["command"] = [
                        {
                            "--smp=2": "--smp=1",
                            "--memory=4G": "--memory=1G",
                            "--reserve-memory=1G": "--reserve-memory=0M",
                        }.get(arg, arg)
                        for arg in service["command"]
                    ]
                elif role in ("kafka-controller", "kafka-broker"):
                    service["environment"]["KAFKA_HEAP_OPTS"] = "-Xms128m -Xmx512m"
                elif role == "zookeeper":
                    service["environment"]["JVMFLAGS"] = "-Xms64m -Xmx256m"
                elif role == "clickhouse":
                    service["mem_limit"] = "3g"
                service.pop("build", None)
                services[f"{role}-{node['id']}"] = service
    configs["router"] = {"content": _render_clickhouse_router_config(endpoints["clickhouse_hosts"])}
    services["clickhouse-router"] = {
        "image": "haproxy:3.2.27-alpine",
        "configs": [{"source": "router", "target": "/usr/local/etc/haproxy/haproxy.cfg"}],
    }
    services["db"] = {
        "image": "postgres:15.12-alpine",
        "environment": {
            "POSTGRES_DB": "posthog",
            "POSTGRES_USER": "posthog",
            "POSTGRES_PASSWORD": endpoints["postgres_superuser_password"],
        },
        "volumes": ["lab-db:/var/lib/postgresql/data"],
    }
    volumes["lab-db"] = {}
    services["redis7"] = {"image": "redis:7.2-alpine"}
    services["migrator"] = {
        "image": "private-posthog-app:local",
        "pull_policy": "never",
        "profiles": ["init"],
        "command": ["./bin/migrate", "--scope=clickhouse"],
        "volumes": [f"{REPOSITORY_ROOT}/posthog:/code/posthog:ro"],
        "environment": {
            "SITE_URL": "http://localhost",
            "OIDC_RSA_PRIVATE_KEY": generate_oidc_key(),
            "PYTHONDONTWRITEBYTECODE": "1",
            "OPT_OUT_CAPTURE": "1",
            "SECRET_KEY": secrets.token_hex(48),
            "ENCRYPTION_SALT_KEYS": secrets.token_hex(16),
            "DEPLOYMENT": "hobby",
            "DATABASE_URL": f"postgresql://posthog:{endpoints['postgres_superuser_password']}@db:5432/posthog",
            "REDIS_URL": "redis://redis7:6379/0",
            "CLICKHOUSE_HOST": "clickhouse-router",
            "CLICKHOUSE_USER": endpoints["clickhouse_user"],
            "CLICKHOUSE_PASSWORD": endpoints["clickhouse_password"],
            "CLICKHOUSE_DATABASE": "posthog",
            "CLICKHOUSE_SECURE": "false",
            "CLICKHOUSE_LOGS_CLUSTER_HOST": "clickhouse-router",
            "CLICKHOUSE_LOGS_CLUSTER_SECURE": "false",
            "KAFKA_HOSTS": endpoints["kafka_hosts"],
            "SELF_MANAGED_LOCAL_FEATURES": "true",
            **clickhouse_layout_environment(endpoints),
        },
    }
    _configure_migration_credentials(services["migrator"]["environment"], endpoints)
    services["kafka-init"] = {
        "image": DATA_IMAGES["redpanda"],
        "profiles": ["init"],
        "entrypoint": ["/bin/sh"],
        "command": ["/init-topics.sh"],
        "environment": {
            "KAFKA_HOSTS": endpoints["kafka_hosts"],
            "KAFKA_TOPIC_REPLICATION_FACTOR": "3",
            "KAFKA_EVENT_PARTITIONS": str(sum(len(group) for group in clickhouse_shards(cluster))),
        },
        "volumes": [
            f"{REPOSITORY_ROOT}/docker/kafka/init-topics.sh:/init-topics.sh:ro",
            f"{REPOSITORY_ROOT}/docker/kafka/topics.txt:/topics.txt:ro",
        ],
    }
    result = {
        "name": "posthog-cluster-lab",
        "services": services,
        "volumes": volumes,
        "configs": configs,
        "networks": {"default": {"internal": True, "ipam": {"config": [{"subnet": cluster["client_cidrs"][0]}]}}},
    }
    bound_container_logs(result)
    pin_inline_configs(result)
    return result


def format_kafka(lab: Lab, services: dict[str, Any]) -> None:
    if not lab.kraft:
        raise ValueError("Expected an isolated lab configured for Apache Kafka.")
    servers = []
    for i in range(1, 4):
        for role in ("kafka-controller", "kafka-broker"):
            name = f"{role}-{i}"
            if services.get(name, {}).get("network_mode") != f"service:node-{i}":
                raise ValueError("Expected a broker and a controller on each of the first three lab nodes.")
            servers.append(name)
    lab.compose("up", "-d", "--no-build", "--pull", "never", "--no-recreate", "node-1", "node-2", "node-3")
    for service in servers:
        lab.compose("run", "--rm", "--no-deps", "-T", "--pull", "never", service, "format")


def start_base(lab: Lab, services: dict[str, Any]) -> None:
    names = ["clickhouse-router"]
    for node in range(1, 7):
        roles = data_roles(kraft="kafka-broker-1" in services) if node <= 3 else CLICKHOUSE_NODE_SERVICES
        for role in roles:
            if role == "temporal":
                continue
            name = f"{role}-{node}"
            service = services.get(name, {})
            if (
                service.get("network_mode") != f"service:node-{node}"
                or service.get("profiles")
                or not service.get("healthcheck")
            ):
                raise ValueError(f"Expected {name} on node-{node} in a lab rendered with --with-state.")
            names.append(name)
    lab.compose(
        "up",
        "--detach",
        "--no-build",
        "--pull",
        "never",
        "--no-recreate",
        "--wait",
        "--wait-timeout",
        "420",
        *names,
        timeout=480,
    )
    lab.require_stage_routers()


def start_temporal(lab: Lab) -> None:
    up = (
        "--profile",
        "temporal",
        "up",
        "--detach",
        "--no-build",
        "--pull",
        "never",
        "--no-recreate",
        "--no-deps",
        "--wait",
        "--wait-timeout",
        "240",
    )
    # The first server creates shared cluster metadata. Concurrent inserts can abort the other two servers.
    lab.compose(*up, "temporal-1", timeout=270)
    lab.compose(*up, "temporal-2", "temporal-3", timeout=270)
    lab.compose(
        "--profile",
        "init",
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "--pull",
        "never",
        "temporal-namespace-setup-1",
        timeout=180,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--subnet", default=DEFAULT_SUBNET)
    parser.add_argument("--with-state", action="store_true", help="Add the three replicated state service stacks.")
    parser.add_argument("--kafka-backend", choices=("redpanda", "apache"))
    start = parser.add_mutually_exclusive_group()
    start.add_argument("--format-kafka", metavar="PROJECT", help="Initialize the empty Apache Kafka lab volumes.")
    start.add_argument(
        "--start-base",
        metavar="PROJECT",
        help="Start the data services and all six export routers before Temporal schema setup.",
    )
    start.add_argument(
        "--start-temporal",
        metavar="PROJECT",
        help="Start the three Temporal servers in an existing lab after schema setup and ensure the default namespace exists.",
    )
    args = parser.parse_args()
    directory = args.directory.resolve()
    if directory.is_relative_to(REPOSITORY_ROOT):
        parser.error("Keep the test environment outside the source checkout.")
    project = next(
        (item for item in (args.start_base, args.start_temporal, args.format_kafka) if item is not None), None
    )
    if project is not None:
        if args.with_state or args.subnet != DEFAULT_SUBNET or args.kafka_backend:
            parser.error("Start services separately from rendering a new lab.")
        manifest = directory / "compose.json"
        if (
            not directory.is_dir()
            or directory.stat().st_mode & 0o077
            or not manifest.is_file()
            or manifest.is_symlink()
            or manifest.stat().st_mode & 0o077
        ):
            parser.error("Use an existing private cluster lab and its private Compose file.")
        config = json.loads(manifest.read_text())
        services = config["services"]
        if args.format_kafka is not None:
            format_kafka(Lab(directory, project, False), services)
            return
        for i in range(1, 4):
            server = services.get(f"temporal-{i}", {})
            if server.get("network_mode") != f"service:node-{i}" or not server.get("healthcheck"):
                parser.error("Render a lab with --with-state before starting Temporal.")
        if services.get("temporal-namespace-setup-1", {}).get("network_mode") != "service:node-1":
            parser.error("Expected the lab namespace initializer on node 1.")
        lab = Lab(directory, project, False)
        if args.start_base is not None:
            start_base(lab, services)
        else:
            start_temporal(lab)
        return
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.stat().st_mode & 0o077:
        parser.error("Use a directory only your user can access.")
    cluster = lab_cluster(args.subnet)
    if args.kafka_backend:
        cluster["kafka_backend"] = args.kafka_backend
    endpoint_file = directory / "endpoints.json"
    if not endpoint_file.exists():
        write_endpoints(cluster, "lab.example.com", endpoint_file, [])
    if endpoint_file.stat().st_mode & 0o077:
        parser.error("The test credentials must be private.")
    config = lab_compose(cluster, json.loads(endpoint_file.read_text()), with_state=args.with_state)
    with os.fdopen(os.open(directory / "compose.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
        json.dump(config, output, indent=2)


if __name__ == "__main__":
    main()

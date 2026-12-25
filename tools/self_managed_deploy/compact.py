"""Physical placement for dedicated Kafka, ClickHouse and infrastructure hosts."""

import re
import json
import ipaddress
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.compose_config import application_addresses, is_application_address

PLACEMENT_LABEL = "io.posthog.compact.placement"
LAYOUT_LABEL = "io.posthog.compact.role"
INFRA_SERVICES = (
    "etcd",
    "zookeeper",
    "postgresql",
    "redis",
    "flags-redis",
    "valkey",
    "seaweedfs-postgres-router",
    "seaweedfs",
    "temporal",
)
INFRA_PORTS = {
    "postgres_hosts": 5433,
    "redis_hosts": 6379,
    "flags_redis_hosts": 6380,
    "valkey_hosts": 6381,
    "temporal_hosts": 7233,
    "seaweedfs_hosts": 8333,
}
FIELDS = {
    "layout",
    "app_addresses",
    "infrastructure_address",
    "kafka_address",
    "kafka_backend",
    "kafka_brokers",
    "clickhouse_addresses",
    "extra_clickhouse_shards",
    "client_cidrs",
    "storage_roots",
    "kafka_retention_ms",
    "seaweedfs_volume_size_mb",
    "event_partitions",
    "clickhouse_write_ack",
}


def kafka_service(role: str, number: int) -> str:
    return f"kafka-{role}" + (f"-{number}" if number != 1 else "")


@dataclass(frozen=True, slots=True, kw_only=True)
class CompactLayout:
    apps: dict[str, str]
    infra: str
    kafka: str
    brokers: int
    shards: list[list[dict[str, Any]]]
    roots: dict[str, str]
    partitions: int
    write_ack: str

    @property
    def addresses(self) -> dict[str, str]:
        return {
            "infra": self.infra,
            "kafka": self.kafka,
            **{n["name"]: n["address"] for group in self.shards for n in group},
        }

    @property
    def coordination(self) -> list[dict[str, Any]]:
        return [
            {"name": name, "address": address, "id": index}
            for index, (name, address) in enumerate(
                [("infra", self.infra), ("app-1", self.apps["app-1"]), ("app-2", self.apps["app-2"])], 1
            )
        ]

    @property
    def kafka_nodes(self) -> list[dict[str, Any]]:
        return [
            {
                "id": i,
                "name": f"kafka-{i}",
                "address": self.kafka,
                "broker_port": 9090 + 2 * i,
                "controller_port": 9091 + 2 * i,
            }
            for i in range(1, self.brokers + 1)
        ]

    @property
    def endpoints(self) -> dict[str, Any]:
        return {
            "app_addresses": self.apps,
            **{key: f"{self.infra}:{port}" for key, port in INFRA_PORTS.items()},
            "etcd_endpoints": ",".join(f"http://{node['address']}:2379" for node in self.coordination),
            "kafka_hosts": ",".join(f"{self.kafka}:{n['broker_port']}" for n in self.kafka_nodes),
            "clickhouse_hosts": ",".join(f"{n['address']}:9000" for group in self.shards for n in group),
        }

    @property
    def descriptor(self) -> dict[str, Any]:
        return {
            "layout": "compact",
            "app_addresses": self.apps,
            "infrastructure_address": self.infra,
            "kafka_address": self.kafka,
            "kafka_backend": "apache",
            "kafka_brokers": self.brokers,
            "event_partitions": self.partitions,
            "clickhouse_addresses": [n["address"] for n in self.shards[0]],
            "clickhouse_write_ack": self.write_ack,
            "extra_clickhouse_shards": [[n["address"] for n in group] for group in self.shards[1:]],
            "client_cidrs": [f"{ip}/32" for ip in [self.infra, *self.apps.values()]],
            "storage_roots": self.roots,
        }

    def configure_host(self, compose: dict[str, Any], role: str, node: str) -> None:
        compose["name"] = f"posthog-compact-{node}"
        if role == "app":
            for section in ("networks", "volumes"):
                for definition in compose.get(section, {}).values():
                    if definition and not definition.get("external"):
                        definition.pop("name", None)
        for service in compose["services"].values():
            service.setdefault("labels", {})[LAYOUT_LABEL] = role
        anchor = {"app": "web", "infra": "postgresql", "clickhouse": "clickhouse", "kafka": "kafka-client"}[role]
        compose["services"][anchor]["labels"][PLACEMENT_LABEL] = json.dumps(
            self.descriptor, separators=(",", ":"), sort_keys=True
        )
        if role in self.roots:
            for name, volume in compose["volumes"].items():
                volume.update(
                    driver="local", driver_opts={"type": "none", "o": "bind", "device": f"{self.roots[role]}/{name}"}
                )


def compact_layout(cluster: dict[str, Any]) -> CompactLayout | None:
    if "layout" not in cluster:
        if {
            "infrastructure_address",
            "kafka_address",
            "kafka_brokers",
            "clickhouse_addresses",
            "storage_roots",
            "extra_clickhouse_shards",
            "event_partitions",
            "clickhouse_write_ack",
        } & cluster.keys():
            raise ValueError("Set layout to compact for dedicated hosts.")
        return None
    if cluster["layout"] != "compact" or cluster.keys() - FIELDS or cluster.get("kafka_backend") != "apache":
        raise ValueError("Use the compact cluster fields with kafka_backend set to apache.")
    apps = application_addresses(cluster.get("app_addresses"))
    infrastructure = cluster.get("infrastructure_address")
    kafka = cluster.get("kafka_address")
    brokers = cluster.get("kafka_brokers", 1)
    retention = cluster.get("kafka_retention_ms", 86400000)
    volume = cluster.get("seaweedfs_volume_size_mb", 30720)
    if (
        type(retention) is not int
        or not 60_000 <= retention <= 2**63 - 1
        or type(volume) is not int
        or not 1 <= volume <= 30720
    ):
        raise ValueError("Check the event retention and SeaweedFS volume size.")
    ack = cluster.get("clickhouse_write_ack", "one")
    if ack not in ("one", "majority"):
        raise ValueError("Use one or majority for clickhouse_write_ack.")
    partitions = cluster.get("event_partitions", 6)
    if type(brokers) is not int or brokers not in (1, 3):
        raise ValueError("Set kafka_brokers to 1 or 3.")
    if type(partitions) is not int or not 2 <= partitions <= 999:
        raise ValueError("Use 2 to 999 event partitions.")
    roots = cluster.get("storage_roots")
    if (
        not isinstance(roots, dict)
        or set(roots) != {"infra", "kafka", "clickhouse"}
        or not all(
            isinstance(path, str) and re.fullmatch(r"/(?:mnt|srv|data)(?:/[a-zA-Z0-9_-][a-zA-Z0-9_.-]*)+", path)
            for path in roots.values()
        )
    ):
        raise ValueError("Set a dedicated mount path under /mnt, /srv or /data for each data role.")
    first = cluster.get("clickhouse_addresses")
    extra = cluster.get("extra_clickhouse_shards", [])
    if not isinstance(first, list) or len(first) not in (1, 2) or not isinstance(extra, list) or len(extra) > 98:
        raise ValueError("Provide one or two ClickHouse addresses per shard.")
    addresses = [*apps.values(), infrastructure, kafka]
    shards = []
    for group in [first, *extra]:
        if not isinstance(group, list) or len(group) != len(first):
            raise ValueError("Use the same number of replicas for every ClickHouse shard.")
        shards.append(
            [{"name": f"ch-{len(shards) * len(first) + i}", "address": ip, "id": i} for i, ip in enumerate(group, 1)]
        )
        addresses.extend(group)
    if not all(is_application_address(ip) for ip in addresses) or len(set(addresses)) != len(addresses):
        raise ValueError("Use separate private IPv4 addresses for all compact hosts.")
    ranges = cluster.get("client_cidrs")
    if not isinstance(ranges, list) or not ranges:
        raise ValueError("Specify the private application client_cidrs.")
    nets = [ipaddress.ip_network(str(value), strict=False) for value in ranges]
    if (
        len(set(nets)) != len(nets)
        or not all(
            is_application_address(str(net.network_address)) and is_application_address(str(net.broadcast_address))
            for net in nets
        )
        or not all(any(ipaddress.ip_address(ip) in net for net in nets) for ip in [*apps.values(), infrastructure])
    ):
        raise ValueError("Include both application hosts and infrastructure in private client_cidrs.")
    return CompactLayout(
        apps=apps,
        infra=infrastructure,
        kafka=kafka,
        brokers=brokers,
        shards=shards,
        roots=roots,
        partitions=partitions,
        write_ack=ack,
    )


def endpoint_layout(endpoints: dict[str, Any], cluster: dict[str, Any] | None = None) -> CompactLayout | None:
    source = endpoints.get("compact_cluster", {})
    if not isinstance(source, dict) or ("compact_cluster" in endpoints and source.get("layout") != "compact"):
        raise ValueError("Check the compact cluster declaration in the endpoints.")
    layout = compact_layout(source)
    if cluster is not None and compact_layout(cluster) != layout:
        raise ValueError("The endpoint placement differs from the cluster.")
    if layout:
        for field, value in layout.endpoints.items():
            if endpoints.get(field) != value:
                raise ValueError(f"{field} differs from the compact cluster.")
    return layout


def host_layout(services: dict[str, Any]) -> tuple[str, CompactLayout] | None:
    roles = {spec.get("labels", {}).get(LAYOUT_LABEL) for spec in services.values()}
    if roles == {None} or not roles:
        return None
    if len(roles) != 1 or not roles <= {"app", "infra", "kafka", "clickhouse"}:
        raise ValueError("Expected one compact host role.")
    role = roles.pop()
    key = {"app": "web", "infra": "postgresql", "kafka": "kafka-client", "clickhouse": "clickhouse"}[role]
    raw = services.get(key, {}).get("labels", {}).get(PLACEMENT_LABEL)
    if not isinstance(raw, str):
        raise ValueError("Missing compact host placement.")
    placement = json.loads(raw)
    if not isinstance(placement, dict) or not (layout := compact_layout(placement)):
        raise ValueError("Invalid compact host placement.")
    return role, layout


def local_addresses() -> set[str]:
    interfaces = json.loads(
        subprocess.run(["ip", "-j", "-4", "address", "show", "up"], check=True, capture_output=True, timeout=10).stdout
    )
    return {
        a["local"]
        for interface in interfaces
        for a in interface.get("addr_info", [])
        if a["family"] == "inet" and a["scope"] == "global"
    }


def check_node_address(compose: dict[str, Any], *, addresses: set[str] | None = None) -> None:
    placement = host_layout(compose["services"])
    if placement is None:
        return
    role, layout = placement
    hosts = layout.apps | layout.addresses
    project = compose.get("name", "")
    node = project.removeprefix("posthog-compact-")
    if not project.startswith("posthog-compact-") or node not in hosts:
        raise ValueError("Use the project name from the compact release.")
    expected_role = "app" if node in layout.apps else "clickhouse" if node.startswith("ch-") else node
    if role != expected_role:
        raise ValueError("The project name and host role differ.")
    local = local_addresses() if addresses is None else addresses
    if local.intersection(hosts.values()) != {hosts[node]}:
        raise ValueError("This host must have its own private address and no other compact node address.")


def check_existing_volumes(compose: dict[str, Any], *, require_all: bool = False) -> None:
    project = compose["name"]
    if not re.fullmatch(r"posthog-compact-(infra|kafka|ch-[1-9][0-9]*)", project):
        raise ValueError("Use the original compact data project name.")
    expected = {}
    for name, definition in compose["volumes"].items():
        full_name = f"{project}_{name}"
        if definition.get("external") or definition.get("name", full_name) != full_name:
            raise ValueError("Use only project-scoped volumes for compact data.")
        expected[full_name] = definition["driver_opts"]
    try:
        names = subprocess.check_output(["docker", "volume", "ls", "--quiet"], text=True, timeout=15).splitlines()
        found = sorted(expected.keys() & set(names))
        if require_all and len(found) != len(expected):
            raise ValueError("Some expected Docker volumes are missing.")
        if not found:
            return
        details = json.loads(subprocess.check_output(["docker", "volume", "inspect", *found], timeout=15))
        if sorted(v["Name"] for v in details) != found:
            raise ValueError("Could not verify all existing data volumes.")
        for volume in details:
            name = volume["Name"]
            options = expected[name]
            labels = volume.get("Labels") or {}
            if (
                volume["Driver"] != "local"
                or volume["Options"] != options
                or labels.get("com.docker.compose.project") != project
                or labels.get("com.docker.compose.volume") != name.removeprefix(project + "_")
                or not Path(options["device"]).is_dir()
            ):
                raise ValueError(f"Check the existing Docker volume and data path for {name}.")
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError, KeyError, TypeError) as exc:
        raise ValueError("Unable to verify existing Docker data volumes.") from exc


def check_storage_mounts(compose: dict[str, Any], *, prepare: bool = False, require_all: bool = False) -> None:
    host = host_layout(compose["services"])
    if not host or host[0] == "app":
        return
    role, layout = host
    root = Path(layout.roots[role])
    if (
        not root.is_dir()
        or root.resolve() != root
        or not root.is_mount()
        or root.stat().st_dev == Path("/").stat().st_dev
    ):
        raise ValueError(f"Mount the dedicated data disk at {root} before starting {role}.")
    volumes = compose.get("volumes", {})
    if not volumes:
        raise ValueError("Missing persistent volume definitions.")
    for name, volume in volumes.items():
        target = root / name
        if (
            not re.fullmatch(r"[a-z][a-z0-9-]*", name)
            or volume.get("driver") != "local"
            or volume.get("driver_opts") != {"type": "none", "o": "bind", "device": str(target)}
        ):
            raise ValueError(f"Check the {role} volume mapping.")
    for name in volumes:
        target = root / name
        if target.is_symlink() or (
            target.exists() and (not target.is_dir() or target.stat().st_dev != root.stat().st_dev)
        ):
            raise ValueError(f"Check the volume path {target}.")
    check_existing_volumes(compose, require_all=require_all)
    for name in volumes:
        target = root / name
        if prepare and not target.exists():
            target.mkdir(mode=0o750)
        if not target.is_dir() or target.resolve() != target or target.stat().st_dev != root.stat().st_dev:
            raise ValueError(f"Prepare the dedicated volume directory {target}.")

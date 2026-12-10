import os
import re
import copy
import json
import shutil
import argparse
import tempfile
import ipaddress
import subprocess
from pathlib import Path
from xml.etree import ElementTree as ET

REPO = Path(__file__).resolve().parents[2]
CONFIG = REPO / "docker/clickhouse"
CONTINUOUS_RESTART = "unless-stopped"
CLIENT_CA_PATH = "/run/posthog/clickhouse-ca.crt"
REMOVED = {"kafka", "clickhouse", "zookeeper"}
SHARDS = (("ch-s1-r1", "ch-s1-r2"), ("ch-s2-r1", "ch-s2-r2"))
SHARDED = {"posthog", "posthog_migrations", "posthog_writable", "posthog_primary_replica"}
NATIVE_PORT = 9440
KAFKA_SYSTEM_DISK_ROOT = Path("/var/lib/posthog-overseas")
HTTP_PORT = 8443
PROXY_NAMES = set(REMOVED) | {"ch-query"}
INFRASTRUCTURE = {
    "db",
    "redis7",
    "valkey",
    "objectstorage",
    "seaweedfs",
    "browserless",
    "elasticsearch",
    "temporal",
    "temporal-ui",
    "temporal-admin-tools",
    "kafka-init",
    "kafka_ui",
    "zookeeper",
}
CLICKHOUSE_ENV_KEYS = (
    "CLICKHOUSE_APP_PASSWORD",
    "CLICKHOUSE_DEFAULT_PASSWORD",
    "CLICKHOUSE_API_PASSWORD",
    "CLICKHOUSE_DICT_READER_PASSWORD",
)
HOSTNAME = re.compile(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*", re.I)


class Topology:
    native_ports = {name: 19441 + index for index, name in enumerate(name for shard in SHARDS for name in shard)}

    def __init__(self, config: dict):
        self.addresses = {}
        for role in ("app", "kafka", "clickhouse"):
            address = ipaddress.IPv4Address(config[f"{role}_ip"])
            if address.is_loopback or address.is_unspecified or address.is_multicast or not address.is_private:
                raise ValueError(f"{role}_ip must be the private IPv4 address of the host")
            self.addresses[role] = str(address)
        if len(set(self.addresses.values())) != 3:
            raise ValueError("app, kafka and clickhouse must use different hosts")

        self.app_public_bind = str(ipaddress.IPv4Address(config.get("app_public_bind_ip", "0.0.0.0")))
        self.query_host = config["clickhouse_query_host"]
        self.instance_domain = config["clickhouse_instance_domain"]
        for hostname in (self.query_host, self.instance_domain):
            if not HOSTNAME.fullmatch(hostname) or hostname in PROXY_NAMES:
                raise ValueError(f"Invalid ClickHouse DNS name: {hostname!r}")

        self.disk_a = absolute_path(config, "clickhouse_disk_a")
        self.disk_b = absolute_path(config, "clickhouse_disk_b")
        if self.disk_a == self.disk_b or self.disk_a in self.disk_b.parents or self.disk_b in self.disk_a.parents:
            raise ValueError("ClickHouse disk mount points must be separate directories")
        self.certificates = absolute_path(config, "clickhouse_certificate_dir")
        self.kafka_data = absolute_path(config, "kafka_data_dir")
        self.kafka_allow_system_disk = config.get("kafka_allow_system_disk", False)
        if type(self.kafka_allow_system_disk) is not bool:
            raise ValueError("kafka_allow_system_disk must be true or false")
        self.kafka_cores = positive_integer(config, "kafka_cores")
        self.kafka_memory = config["kafka_memory"]
        if not re.fullmatch(r"[1-9][0-9]*[MG]", self.kafka_memory):
            raise ValueError("kafka_memory must be a positive number followed by M or G")
        self.kafka_retention_ms = positive_integer(config, "kafka_retention_ms")
        self.clickhouse_memory = positive_integer(config, "clickhouse_memory_bytes")

    @property
    def kafka_endpoint(self) -> str:
        return f"{self.addresses['kafka']}:9092"

    def data_path(self, name: str) -> Path:
        disk = self.disk_a if name in {"ch-s1-r1", "ch-s2-r2"} else self.disk_b
        return disk / name

    def instance_host(self, name: str) -> str:
        return f"{name}.{self.instance_domain}"

    def port(self, role: str, published: int, target: int) -> str:
        return f"{self.addresses[role]}:{published}:{target}"


def absolute_path(config: dict, key: str) -> Path:
    path = Path(config[key])
    if not path.is_absolute() or path == Path("/") or ".." in path.parts or "$" in str(path):
        raise ValueError(f"{key} must be an absolute directory path")
    return path


def positive_integer(config: dict, key: str) -> int:
    value = config[key]
    if type(value) is not int or value <= 0:
        raise ValueError(f"{key} must be a positive integer")
    return value


def bind(source: Path, target: str, *, readonly: bool = True) -> dict:
    return {
        "type": "bind",
        "source": str(source),
        "target": target,
        "read_only": readonly,
        "bind": {"create_host_path": False},
    }


def zookeeper(topology: Topology, role: str) -> dict:
    roles = tuple(topology.addresses)
    return {
        "image": "zookeeper:3.7.0",
        "restart": CONTINUOUS_RESTART,
        "ports": [topology.port(role, port, port) for port in (2181, 2888, 3888)],
        "environment": {
            "ZOO_MY_ID": str(roles.index(role) + 1),
            "ZOO_SERVERS": " ".join(
                f"server.{index}={topology.addresses[peer]}:2888:3888;2181" for index, peer in enumerate(roles, 1)
            ),
            "ZOO_AUTOPURGE_PURGEINTERVAL": "1",
            "ZOO_AUTOPURGE_SNAPRETAINCOUNT": "3",
            "ZOO_CFG_EXTRA": "quorumListenOnAllIPs=true 4lw.commands.whitelist=srvr,ruok",
        },
        "volumes": ["zookeeper-data:/data", "zookeeper-datalog:/datalog"],
    }


def service_stack(role: str, topology: Topology) -> dict:
    return {
        "name": f"posthog-overseas-{role}",
        "services": {"zookeeper": zookeeper(topology, role)},
        "volumes": {"zookeeper-data": {}, "zookeeper-datalog": {}},
    }


def kafka(topology: Topology, output: Path) -> dict:
    compose = service_stack("kafka", topology)
    bootstrap = output / "redpanda-bootstrap.yaml"
    write_file(
        bootstrap,
        json.dumps(
            {
                "auto_create_topics_enabled": True,
                "default_topic_replications": 1,
                "log_retention_ms": topology.kafka_retention_ms,
            },
            indent=2,
        )
        + "\n",
        mode=0o644,
    )
    compose["services"]["kafka"] = {
        "image": "docker.io/redpandadata/redpanda:v25.1.9",
        "restart": CONTINUOUS_RESTART,
        "command": [
            "redpanda",
            "start",
            "--kafka-addr=internal://0.0.0.0:9092",
            f"--advertise-kafka-addr=internal://{topology.kafka_endpoint}",
            "--rpc-addr=0.0.0.0:33145",
            "--advertise-rpc-addr=kafka:33145",
            "--schema-registry-addr=0.0.0.0:8081",
            f"--smp={topology.kafka_cores}",
            f"--memory={topology.kafka_memory}",
            "--reserve-memory=0M",
        ],
        "ports": [topology.port("kafka", port, port) for port in (9092, 8081)],
        "ulimits": {"nofile": {"soft": 65536, "hard": 65536}},
        "volumes": [
            bind(topology.kafka_data, "/var/lib/redpanda/data", readonly=False),
            bind(bootstrap, "/etc/redpanda/.bootstrap.yaml"),
        ],
        "healthcheck": {
            "test": ["CMD", "curl", "-fsS", "http://localhost:9644/v1/status/ready"],
            "interval": "10s",
            "timeout": "5s",
            "retries": 12,
        },
    }
    return compose


def node_config(topology: Topology, name: str) -> ET.Element:
    config = ET.parse(CONFIG / "config.d/default.xml").getroot()
    remote_servers = config.find("remote_servers")
    assert remote_servers is not None
    for cluster in remote_servers:
        cluster.clear()
        for members in SHARDS if cluster.tag in SHARDED else SHARDS[:1]:
            shard = ET.SubElement(cluster, "shard")
            ET.SubElement(shard, "internal_replication").text = "true"
            for member in members:
                replica = ET.SubElement(shard, "replica")
                ET.SubElement(replica, "host").text = member
                ET.SubElement(replica, "port").text = str(NATIVE_PORT)
                ET.SubElement(replica, "secure").text = "1"
                ET.SubElement(replica, "user").text = "app"
                ET.SubElement(replica, "password", from_env="CLICKHOUSE_APP_PASSWORD")
    macros = config.find("macros")
    assert macros is not None
    shard_macro = macros.find("shard")
    replica_macro = macros.find("replica")
    assert shard_macro is not None and replica_macro is not None
    shard_macro.text = "01" if name in SHARDS[0] else "02"
    replica_macro.text = name.removeprefix("ch-")
    coordination = ET.SubElement(config, "zookeeper", replace="replace")
    for index, (role, address) in enumerate(topology.addresses.items(), 1):
        node = ET.SubElement(coordination, "node", index=str(index))
        ET.SubElement(node, "host").text = "zookeeper" if role == "clickhouse" else address
        ET.SubElement(node, "port").text = "2181"
    ET.SubElement(config, "listen_host").text = "0.0.0.0"
    ET.SubElement(config, "interserver_http_port", remove="remove")
    ET.SubElement(config, "interserver_https_port").text = "9010"
    ET.SubElement(config, "interserver_http_host").text = name
    ssl = ET.SubElement(config, "openSSL")
    tls_server = ET.SubElement(ssl, "server")
    ET.SubElement(tls_server, "dhParamsFile", remove="remove")
    tls_client = ET.SubElement(ssl, "client")
    ET.SubElement(tls_client, "caConfig").text = "/etc/clickhouse-server/certs/ca.crt"
    ET.SubElement(tls_client, "verificationMode").text = "strict"
    ET.SubElement(config, "max_server_memory_usage").text = str(topology.clickhouse_memory * 9 // 10)
    return config


def clickhouse(topology: Topology, output: Path) -> dict:
    compose = service_stack("clickhouse", topology)
    user_config = ET.parse(CONFIG / "users.xml").getroot()
    grants = user_config.find("./users/app/grants")
    assert grants is not None
    ET.SubElement(grants, "query").text = "GRANT CLUSTER ON *.*"
    for setting, value in (
        ("skip_unavailable_shards", "0"),
        ("prefer_localhost_replica", "0"),
        ("load_balancing", "in_order"),
    ):
        profile = user_config.find("./profiles/default")
        assert profile is not None
        element = profile.find(setting)
        if element is None:
            element = ET.SubElement(profile, setting)
        element.text = value
    write_xml(output / "clickhouse-users.xml", user_config)
    for name, port in topology.native_ports.items():
        config_path = output / f"{name}.xml"
        write_xml(config_path, node_config(topology, name))
        compose["services"][name] = {
            "image": "clickhouse/clickhouse-server:26.6.2.158",
            "hostname": name,
            "restart": CONTINUOUS_RESTART,
            "ports": [topology.port("clickhouse", port, NATIVE_PORT)],
            "mem_limit": topology.clickhouse_memory,
            "healthcheck": {
                "test": [
                    "CMD",
                    "wget",
                    "-q",
                    "--spider",
                    "--ca-certificate=/etc/clickhouse-server/certs/ca.crt",
                    f"https://{name}:{HTTP_PORT}/ping",
                ],
                "interval": "10s",
                "timeout": "5s",
                "retries": 12,
            },
            "environment": {
                **{key: f"${{{key}:?Set {key}}}" for key in CLICKHOUSE_ENV_KEYS},
                "CLICKHOUSE_SKIP_USER_SETUP": "1",
                "CLICKHOUSE_USER": "app",
                "CLICKHOUSE_PASSWORD": "${CLICKHOUSE_APP_PASSWORD:?Set CLICKHOUSE_APP_PASSWORD}",
                "KAFKA_HOSTS": topology.kafka_endpoint,
            },
            "volumes": [
                bind(topology.data_path(name), "/var/lib/clickhouse", readonly=False),
                bind(CONFIG / "config.xml", "/etc/clickhouse-server/config.xml"),
                bind(config_path, "/etc/clickhouse-server/config.d/default.xml"),
                bind(CONFIG / "config.d/ssl.xml", "/etc/clickhouse-server/config.d/ssl.xml"),
                bind(CONFIG / "users.d/hobby-passwords.xml", "/etc/clickhouse-server/users.d/hobby-passwords.xml"),
                bind(output / "clickhouse-users.xml", "/etc/clickhouse-server/users.xml"),
                bind(topology.certificates, "/etc/clickhouse-server/certs"),
                bind(REPO / "posthog/idl", "/idl"),
                bind(CONFIG / "docker-entrypoint-initdb.d" / "init-db.sh", "/docker-entrypoint-initdb.d/init-db.sh"),
                bind(REPO / "posthog/user_scripts", "/var/lib/clickhouse/user_scripts"),
                bind(
                    REPO / "posthog/user_scripts/latest_user_defined_function.xml",
                    "/etc/clickhouse-server/user_defined_function.xml",
                ),
            ],
        }
    proxy_config = output / "haproxy.cfg"
    write_file(proxy_config, haproxy_config(topology), mode=0o644)
    compose["services"]["ch-query"] = {
        "image": "haproxy:3.2.27-alpine",
        "restart": CONTINUOUS_RESTART,
        "ports": [topology.port("clickhouse", port, port) for port in (NATIVE_PORT, HTTP_PORT)],
        "volumes": [bind(proxy_config, "/usr/local/etc/haproxy/haproxy.cfg")],
    }
    return compose


def haproxy_config(topology: Topology) -> str:
    config = [
        "defaults",
        "    mode tcp",
        "    timeout connect 5s",
        "    timeout client 30m",
        "    timeout server 30m",
        "resolvers docker",
        "    nameserver local 127.0.0.11:53",
        "    hold valid 5s",
    ]
    for label, port in (("native", NATIVE_PORT), ("http", HTTP_PORT)):
        config.extend(
            (f"listen {label}", f"    bind :{port}", "    balance roundrobin", "    option httpchk GET /ping")
        )
        for name in topology.native_ports:
            config.append(f"    server {name} {name}:{port} check port 8123 resolvers docker init-addr last,none")
    return "\n".join(config) + "\n"


def application(topology: Topology, source: dict, component_tag: str, rust_context: Path) -> dict:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", component_tag) or component_tag in {"master", "latest"}:
        raise ValueError("Use a fixed component image tag")
    compose = copy.deepcopy(source)
    compose["name"] = "posthog-overseas-app"
    services = compose["services"]
    db_environment = services["clickhouse"].get("environment", {})
    clickhouse_credentials = {
        key: db_environment[key]
        for key in CLICKHOUSE_ENV_KEYS
        if key != "CLICKHOUSE_DEFAULT_PASSWORD" and key in db_environment
    }
    for name in REMOVED:
        services.pop(name, None)
    volumes = compose.setdefault("volumes", {})
    for name in ("clickhouse-data", "kafka-data", "redpanda-data", "zookeeper-logs"):
        volumes.pop(name, None)
    volumes.update({"zookeeper-data": {}, "zookeeper-datalog": {}})
    for value in volumes.values():
        if isinstance(value, dict):
            value.pop("name", None)
    for value in compose.get("networks", {}).values():
        if isinstance(value, dict):
            value.pop("name", None)
    services["zookeeper"] = zookeeper(topology, "app")

    host_map = {name: [topology.instance_host(name), port] for name, port in topology.native_ports.items()}
    app_builds = {
        "web": (
            "posthog-overseas/app:",
            {"context": str(REPO), "dockerfile": "Dockerfile", "args": {"COMMIT_HASH": component_tag}},
        ),
        "plugins": (
            "posthog-overseas/node:",
            {"context": str(REPO), "dockerfile": "Dockerfile.node", "args": {"COMMIT_HASH": component_tag}},
        ),
        "feature-flags": (
            "posthog-overseas/feature-flags:",
            {"context": str(rust_context), "args": {"BIN": "feature-flags"}},
        ),
    }
    builds = {}
    for service_name, (prefix, build) in app_builds.items():
        image = services.get(service_name, {}).get("image", "")
        if image.startswith(prefix):
            builds[image] = build
    clickhouse_hosts = dict.fromkeys(
        [topology.query_host, *(endpoint[0] for endpoint in host_map.values())], topology.addresses["clickhouse"]
    )
    for name, service in services.items():
        image = service.get("image", "")
        if image in builds:
            service["build"] = copy.deepcopy(builds[image])
            service["pull_policy"] = "never"
        elif name in app_builds:
            service.pop("build", None)
        build = service.get("build")
        if build and Path(build.get("context", REPO)).resolve() == REPO / "rust":
            build["context"] = str(rust_context)
        if image.startswith("ghcr.io/posthog/posthog/") and image.endswith(":master"):
            component = image.removesuffix(":master").rsplit("/", 1)[1]
            service["image"] = f"posthog-overseas/{component}:{component_tag}"
            service["pull_policy"] = "never"
            if component == "livestream":
                service["build"] = {"context": str(REPO / "livestream")}
        if name in {"web", "plugins", "feature-flags"} and (
            ":" not in image.rsplit("/", 1)[-1] or image.endswith((":master", ":latest"))
        ):
            raise ValueError(f"{name} requires a fixed image tag or digest in the Hobby env file")
        if name == "proxy":
            for port in service.get("ports", []):
                port["host_ip"] = topology.app_public_bind
            proxy_env = service["environment"]
            if "CADDY_EXTRA_CONFIG" in proxy_env:
                for prefix in ("TEMPORAL_UI", "KAFKA_UI"):
                    domain = proxy_env.get(f"{prefix}_DOMAIN", "")
                    password_hash = proxy_env.get(f"{prefix}_PASSWORD_HASH", "")
                    if domain in ("", "disabled.invalid") or password_hash in ("", "invalid"):
                        proxy_env["CADDY_EXTRA_CONFIG"] = re.sub(
                            rf"(?ms)^\{{\$\$?{prefix}_DOMAIN\}} \{{\n.*?^\}}\n?",
                            "",
                            proxy_env["CADDY_EXTRA_CONFIG"],
                            count=1,
                        )
        dependencies = service.get("depends_on", {})
        for dependency in REMOVED:
            dependencies.pop(dependency, None)
        if name == "kafka-init":
            service["command"] = [arg.replace("kafka:9092", topology.kafka_endpoint) for arg in service["command"]]
            continue
        if name == "kafka_ui":
            service.setdefault("environment", {}).update(
                KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=topology.kafka_endpoint,
                KAFKA_CLUSTERS_0_SCHEMAREGISTRY=f"http://{topology.addresses['kafka']}:8081",
            )
        if name == "db":
            service.pop("ports", None)
        if name in INFRASTRUCTURE:
            continue

        existing_hosts = service.setdefault("extra_hosts", {})
        if isinstance(existing_hosts, list):
            existing_hosts = service["extra_hosts"] = dict(
                host.replace(":", "=", 1).split("=", 1) if "=" not in host else host.split("=", 1)
                for host in existing_hosts
            )
        existing_hosts.update(clickhouse_hosts)
        environment = service.setdefault("environment", {})
        environment.update(clickhouse_credentials)
        environment.update(
            KAFKA_HOSTS=topology.kafka_endpoint,
            CLICKHOUSE_HOST=topology.query_host,
            CLICKHOUSE_DATABASE="posthog",
            CLICKHOUSE_MIGRATIONS_HOST=topology.query_host,
            CLICKHOUSE_LOGS_HOST=topology.query_host,
            CLICKHOUSE_LOGS_CLUSTER_HOST=topology.query_host,
            CLICKHOUSE_LOGS_CLUSTER_PORT=str(NATIVE_PORT),
            CLICKHOUSE_LOGS_CLUSTER_SECURE="true",
            CLICKHOUSE_SECURE="true",
            CLICKHOUSE_VERIFY="true",
            CLICKHOUSE_CA=CLIENT_CA_PATH,
            NODE_EXTRA_CA_CERTS=CLIENT_CA_PATH,
            CLICKHOUSE_HOST_MAP=json.dumps(host_map),
        )
        for key in environment:
            if key.endswith("_KAFKA_HOSTS") and environment[key] in {"kafka", "kafka:9092"}:
                environment[key] = topology.kafka_endpoint
        service.setdefault("volumes", []).append(bind(topology.certificates / "ca.crt", CLIENT_CA_PATH))
        if name == "web":
            service["volumes"] = [
                mount for mount in service["volumes"] if not isinstance(mount, dict) or mount["target"] != "/compose"
            ]
        service.setdefault("depends_on", {})["migrate"] = {"condition": "service_completed_successfully"}

    services["migrate-cyclotron"] = {
        "image": f"posthog-overseas/sqlx-migrate:{component_tag}",
        "build": {"context": str(rust_context), "dockerfile": "Dockerfile.sqlx-migrate"},
        "pull_policy": "never",
        "command": ["cyclotron-node"],
        "environment": {
            "CYCLOTRON_NODE_DATABASE_URL": services["plugins"]["environment"]["CYCLOTRON_NODE_DATABASE_URL"],
        },
        "restart": "no",
        "depends_on": {"db": {"condition": "service_healthy"}},
    }
    services["migrate"] = {
        key: copy.deepcopy(services["web"][key])
        for key in ("image", "environment", "volumes", "networks", "pull_policy", "build", "extra_hosts")
        if key in services["web"]
    }
    services["migrate"].update(
        # ClickHouse migrations read Django instance settings during a fresh deployment.
        command=[
            "bash",
            "-ec",
            "\n".join(
                (
                    "./bin/migrate --scope=postgres --scope=persons",
                    "./bin/migrate --scope=clickhouse",
                    "./bin/migrate --scope=async --scope=tasks-oauth --scope=temporal-schedules",
                )
            ),
        ],
        restart="no",
        depends_on={
            "db": {"condition": "service_healthy"},
            "kafka-init": {"condition": "service_completed_successfully"},
            "migrate-cyclotron": {"condition": "service_completed_successfully"},
        },
    )
    return compose


def prepare_kafka_disk(topology: Topology) -> Path:
    disk = topology.kafka_data
    if disk.resolve() != disk:
        raise ValueError(f"Kafka data path must not use symlinks: {disk}")
    if disk.is_mount() and disk.is_dir():
        return disk
    if not topology.kafka_allow_system_disk:
        raise ValueError(f"Mount the Kafka data disk at {disk} before installing")
    if KAFKA_SYSTEM_DISK_ROOT not in disk.parents:
        raise ValueError(f"Kafka system disk testing requires a dedicated subdirectory of {KAFKA_SYSTEM_DISK_ROOT}")
    disk.mkdir(parents=True, exist_ok=True, mode=0o750)
    return disk


def check_disks(topology: Topology, *, prepare: bool = False) -> None:
    for disk in (topology.disk_a, topology.disk_b):
        if not disk.is_mount():
            raise ValueError(f"Mount the ClickHouse data disk at {disk} before starting the stack")
    if topology.disk_a.stat().st_dev == topology.disk_b.stat().st_dev:
        raise ValueError("ClickHouse data disks must have distinct devices")
    for name in topology.native_ports:
        target = topology.data_path(name)
        if prepare and not target.exists() and not target.is_symlink():
            target.mkdir(mode=0o750)
            os.chown(target, 101, 101)
        if target.resolve() != target or not target.is_dir():
            raise ValueError(f"Create the ClickHouse data directory {target} before starting the stack")
        if target.stat().st_dev != target.parent.stat().st_dev:
            raise ValueError(f"{target} must be on the intended data disk")


def write_file(path: Path, content: str, *, mode: int = 0o600) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("x") as handle:
        os.fchmod(handle.fileno(), mode)
        handle.write(content)
    temporary.replace(path)


def write_xml(path: Path, root: ET.Element) -> None:
    ET.indent(root)
    write_file(path, ET.tostring(root, encoding="unicode") + "\n", mode=0o644)


def load_hobby(env_file: Path) -> dict:
    command = [
        "docker",
        "compose",
        "--env-file",
        str(env_file),
        "-f",
        str(REPO / "docker-compose.hobby.yml"),
        "--profile",
        "*",
        "config",
        "--format",
        "json",
    ]
    return json.loads(subprocess.check_output(command, cwd=REPO, text=True))


def stage_rust_context(source: Path, output: Path) -> Path:
    rust = source / "rust"
    context = output / ".posthog-rust-build-context"
    excluded = {".env", ".git", ".github", "docker", "target", "proto"}

    def ignore_root_paths(directory: str, names: list[str]) -> set[str]:
        return excluded.intersection(names) if Path(directory) == rust else set()

    with tempfile.TemporaryDirectory(dir=output) as directory:
        staged = Path(directory) / "rust"
        shutil.copytree(rust, staged, symlinks=True, ignore=ignore_root_paths)
        shutil.copytree(source / "proto", staged / "proto", symlinks=True)
        if context.exists():
            shutil.rmtree(context)
        staged.rename(context)
    return context


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("app", "kafka", "clickhouse", "check-disks", "prepare-kafka-disk"))
    parser.add_argument("--topology", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--component-tag")
    parser.add_argument("--prepare-disks", action="store_true")
    args = parser.parse_args()
    topology = Topology(json.loads(args.topology.read_text()))
    if args.role == "check-disks":
        check_disks(topology, prepare=args.prepare_disks)
        return
    if args.role == "prepare-kafka-disk":
        print(prepare_kafka_disk(topology))  # noqa: T201
        return
    if args.output is None or args.role == "app" and (args.env_file is None or args.component_tag is None):
        parser.error("--output is required. For app, also pass --env-file and --component-tag")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True, mode=0o700)
    if args.role == "app":
        source = load_hobby(args.env_file.resolve())
        compose = application(topology, source, args.component_tag, stage_rust_context(REPO, output))
    elif args.role == "kafka":
        compose = kafka(topology, output)
    else:
        compose = clickhouse(topology, output)
    write_file(output / f"{args.role}.json", json.dumps(compose, indent=2) + "\n")


if __name__ == "__main__":
    main()

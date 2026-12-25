"""Render a disposable two-application compact deployment without publishing ports."""

import os
import re
import json
import shutil
import logging
import argparse
import ipaddress
import subprocess
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.app_lab import DOMAIN, numbered_project, prepare_app
from tools.self_managed_deploy.cli import REPOSITORY_ROOT, resolve_application
from tools.self_managed_deploy.cluster_health import arp_capacity
from tools.self_managed_deploy.cluster_lab import lab_cluster, lab_router_addresses
from tools.self_managed_deploy.compact import endpoint_layout
from tools.self_managed_deploy.compose_config import bound_container_logs, pin_inline_configs
from tools.self_managed_deploy.data_services import render_data_node_compose
from tools.self_managed_deploy.env_config import write_app_env, write_endpoints
from tools.self_managed_deploy.operations import _geoip_issue, run_operation
from tools.self_managed_deploy.reader import Reader


def lab_config(subnet: str, brokers: int, replicas: int) -> dict[str, Any]:
    base = lab_cluster(subnet)
    network = ipaddress.ip_network(subnet)
    if brokers not in (1, 3) or replicas not in (1, 2):
        raise ValueError("Use 1 or 3 brokers and 1 or 2 ClickHouse replicas.")
    return {
        "layout": "compact",
        "app_addresses": base["app_addresses"],
        "infrastructure_address": str(network[11]),
        "kafka_address": str(network[12]),
        "kafka_backend": "apache",
        "kafka_brokers": brokers,
        "kafka_retention_ms": 86400000,
        "clickhouse_write_ack": "one",
        "clickhouse_addresses": [str(network[i + 13]) for i in range(replicas)],
        "client_cidrs": [subnet],
        "seaweedfs_volume_size_mb": 256,
        "storage_roots": {"infra": "/mnt/infra", "kafka": "/mnt/kafka", "clickhouse": "/mnt/clickhouse"},
    }


def lab_data(cluster: dict[str, Any], endpoints: dict[str, Any], project: str) -> dict[str, Any]:
    numbered_project(project)
    layout = endpoint_layout(endpoints, cluster)
    if (
        not layout
        or len(layout.shards) != 1
        or cluster != lab_config(cluster["client_cidrs"][0], layout.brokers, len(layout.shards[0]))
    ):
        raise ValueError("Use a generated compact lab configuration.")
    nodes: dict[str, Any] = {}
    configs: dict[str, Any] = {}
    volumes: dict[str, Any] = {}
    for name, address in layout.addresses.items():
        anchor = "host-" + name
        nodes[anchor] = {
            "image": "redis:7.2-alpine",
            "entrypoint": ["sleep", "2147483647"],
            "init": True,
            "hostname": anchor,
            "pull_policy": "never",
            "networks": {"default": {"ipv4_address": address}},
        }
        rendered = render_data_node_compose(cluster, name, endpoints)
        suffix = "-" + name.removeprefix("ch-") if name.startswith("ch-") else ""
        for role, service in rendered["services"].items():
            if service.get("network_mode") != "host" or service.get("ports") or service.get("privileged"):
                raise ValueError("Unexpected data service network configuration.")
            service.update(network_mode=f"service:{anchor}", pull_policy="never", restart="no")
            service.pop("build", None)
            if suffix and service.get("depends_on"):
                service["depends_on"] = {key + suffix: value for key, value in service["depends_on"].items()}
            for mount in service.get("configs", []):
                key = mount["source"]
                config = rendered["configs"][key]
                if key in {f"clickhouse-{reader.value}" for reader in Reader}:
                    # A lab router has its own container IP. On a CVM the source is the application host.
                    for node, router in lab_router_addresses(endpoints).items():
                        config["content"] = config["content"].replace(
                            f"<ip>{layout.apps[node]}</ip>", f"<ip>{router}</ip>"
                        )
                configs[key + suffix] = config
                mount["source"] = key + suffix
            for index, mount in enumerate(service.get("volumes", [])):
                if isinstance(mount, str):
                    source, target = mount.split(":", 1)
                    if source not in rendered["volumes"]:
                        raise ValueError("Use isolated test volumes.")
                    volumes[source + suffix] = {}
                    service["volumes"][index] = f"{source}{suffix}:{target}"
                elif not mount.get("read_only"):
                    raise ValueError("Keep host files read-only in the data lab.")
            if role.startswith(("kafka-broker", "kafka-controller")):
                service["environment"]["KAFKA_HEAP_OPTS"] = "-Xms128m -Xmx512m"
            elif role == "zookeeper":
                service["environment"]["JVMFLAGS"] = "-Xms64m -Xmx256m"
            elif role == "clickhouse":
                service["mem_limit"] = "4g"
            nodes[role + suffix] = service
    data = {
        "name": project,
        "services": nodes,
        "configs": configs,
        "volumes": volumes,
        "networks": {"default": {"internal": True, "ipam": {"config": [{"subnet": cluster["client_cidrs"][0]}]}}},
    }
    bound_container_logs(data)
    pin_inline_configs(data)
    return data


def save(directory: Path, name: str, value: dict[str, Any]) -> None:
    with os.fdopen(os.open(directory / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as target:
        json.dump(value, target, indent=2)
        target.write("\n")


def render(directory: Path, project: str, subnet: str, app_subnet: str, brokers: int, replicas: int) -> None:
    if not re.fullmatch(r"posthog-cluster-lab[1-9][0-9]*", project) or directory.resolve().is_relative_to(
        REPOSITORY_ROOT
    ):
        raise ValueError("Use a numbered lab project and a private directory outside the checkout.")
    cluster = lab_config(subnet, brokers, replicas)
    directory.mkdir(mode=0o700)
    save(directory, "cluster.json", cluster)
    endpoint_file = directory / "endpoints.json"
    write_endpoints(cluster, DOMAIN, endpoint_file, [f"{ipaddress.ip_network(app_subnet)[10]}/32"])
    endpoints = json.loads(endpoint_file.read_bytes())
    env = directory / "app.env"
    write_app_env(endpoints, "local", env)
    data = lab_data(cluster, endpoints, project)
    (directory / "share").mkdir(mode=0o755)
    resolved = resolve_application(REPOSITORY_ROOT / "docker-compose.hobby.yml", env)
    app = prepare_app(
        resolved,
        endpoints,
        directory,
        project,
        cached_workers=False,
        dual_app=True,
        exercise_restarts=True,
        app_subnet=app_subnet,
    )
    if any(
        s.get("privileged")
        or s.get("ports")
        or s.get("network_mode") not in {None, "service:app-vpc", "service:second-app-vpc"}
        for s in app["services"].values()
    ):
        raise ValueError("Keep the compact application lab on internal networks.")
    for name, network in app["networks"].items():
        if name != "default":
            if network.get("external") or not network.get("internal"):
                raise ValueError("Only the data lab network can be shared.")
            network.pop("name", None)
    for volume in app["volumes"].values():
        if volume:
            if volume.get("external") or volume.get("driver_opts"):
                raise ValueError("Use private volumes for the compact lab.")
            volume.pop("name", None)
    save(directory, "compose.json", data)
    save(directory, "app.json", app)


def fresh_projects(project: str, app_project: str) -> None:
    if numbered_project(project) != app_project:
        raise ValueError("Use two matching lab projects.")
    for name in (project, app_project):
        for kind in ("container", "volume", "network"):
            options = ["--all"] if kind == "container" else []
            matches = subprocess.check_output(
                ["docker", kind, "ls", *options, "-q", "--filter", f"label=com.docker.compose.project={name}"],
                timeout=30,
                text=True,
            )
            if matches.strip():
                raise ValueError(f"The {name} project has existing {kind} resources. Choose an unused lab number.")
    volumes = subprocess.check_output(["docker", "volume", "ls", "-q"], timeout=20, text=True)
    if any(v.startswith((project + "_", app_project + "_")) for v in volumes.splitlines()):
        raise ValueError("The lab volume names are already in use.")


def bootstrap(directory: Path, project: str, geoip: Path) -> None:
    from tools.self_managed_deploy.app_probe import host_services
    from tools.self_managed_deploy.compact_runtime import validate_projects

    cluster, _, app = validate_projects(directory, project)
    fresh_projects(project, app["name"])
    if (pressure := arp_capacity()) and pressure["entries"] * 10 >= pressure["limit"] * 9:
        raise RuntimeError("Free IPv4 neighbor capacity before starting a new lab.")
    database = directory / "share" / "GeoLite2-City.mmdb"
    if geoip.name != database.name or _geoip_issue(geoip):
        raise ValueError("Select a readable GeoLite2-City.mmdb.")
    with database.open("xb") as dest, geoip.open("rb") as source:
        shutil.copyfileobj(source, dest)
    database.chmod(0o644)
    base = ["docker", "compose", "--progress", "quiet", "--parallel", "8"]
    data = [*base, "-p", project, "-f", str(directory / "compose.json")]
    apps = [*base, "-p", app["name"], "-f", str(directory / "app.json")]
    for command in (data, apps):
        images = subprocess.check_output([*command, "--profile", "*", "config", "--images"], text=True, timeout=60)
        subprocess.run(
            ["docker", "image", "inspect", "--format", "{{.Id}}", *sorted(set(images.splitlines()))],
            stdout=subprocess.DEVNULL,
            check=True,
            timeout=60,
        )
    services = json.loads((directory / "compose.json").read_bytes())["services"]
    first = host_services(app)
    up = ["up", "--detach", "--no-build", "--pull", "never", "--no-recreate"]
    ready = [*up, "--wait", "--wait-timeout", "420"]
    run = ["run", "--rm", "--no-deps", "--pull", "never", "-T"]

    def invoke(cmd: list[str], *args: str) -> None:
        stage = (
            "default services" if args == tuple(ready) else " ".join(args[-2:]) if args[-1] == "format" else args[-1]
        )
        logging.info("Starting %s on %s.", stage, cmd[cmd.index("-p") + 1])
        subprocess.run([*cmd, *args], check=True, timeout=480)

    invoke(data, *up, *[n for n in services if n.startswith("host-")])
    for service in sorted(services):
        if service.startswith(("kafka-controller", "kafka-broker")):
            invoke(data, *run, service, "format")
    logging.info("Formatted %d broker and controller pairs.", cluster["kafka_brokers"])
    invoke(apps, *up, "app-vpc", "second-app-vpc", "etcd", "second-etcd", "zookeeper", "second-zookeeper")
    invoke(data, *ready)
    invoke(data, "--profile", "init", *run, "temporal-schema-setup")
    invoke(data, "--profile", "temporal", *ready, "temporal")
    invoke(data, "--profile", "init", *run, "temporal-namespace-setup")
    logging.info("Initializing fresh schemas and application topics.")
    if run_operation("migrate", directory / "app.json", confirm=True):
        raise RuntimeError("The compact lab migrations failed. Keep the private migration log for diagnosis.")
    invoke(apps, *ready, *sorted(first))
    invoke(apps, *ready)
    logging.info("Both applications started. Verify the new lab with compact_probe.")


EXIT_FORMAT = "{{.Service}} {{.State}} {{.ExitCode}}"


def check_shutdown(output: str, expected: set[str], *, application: bool = False) -> None:
    rows = [line.split() for line in output.splitlines()]
    if not expected or len(rows) != len(expected) or {row[0] for row in rows if len(row) == 3} != expected:
        raise RuntimeError("Check the expected container list and exit codes.")
    abnormal = {}
    for name, state, code in rows:
        if state != "exited" or code not in {"0", "143"}:
            abnormal[name] = f"{state} ({code})"
    if abnormal:
        if not application or any(state != "exited" or code == "137" for _, state, code in rows):
            raise RuntimeError(f"Unexpected shutdown results for the compact lab {abnormal}.")
        logging.warning("Check the application exit codes after shutdown %s.", abnormal)


def stop_lab(directory: Path, project: str) -> None:
    from tools.self_managed_deploy.compact_runtime import CompactApp

    app = CompactApp(directory, project, False)
    keep = {"app-vpc", "etcd", "zookeeper"}
    if not keep <= app.first:
        raise ValueError("Check both application coordination groups before stopping the lab.")
    workloads = sorted(prefix + name for name in app.first - keep for prefix in ("", "second-"))
    data = app.lab.compose("config", "--services").splitlines()
    postgres = app.lab.compose("ps", "-q", "postgresql").strip()
    if not re.fullmatch("[0-9a-f]{12,64}", postgres):
        raise ValueError("Expected a single PostgreSQL container.")
    servers = [n for n in data if re.fullmatch("clickhouse-[0-9]+", n)]
    routers = [n for n in data if n.startswith("clickhouse-stage-router-")]
    kafka = [n for n in data if n.startswith("kafka-")]
    if not workloads or not servers or len(servers) != len(routers) or "kafka-broker" not in kafka:
        raise ValueError("Check the compact lab service groups before stopping any containers.")
    logging.info("Stopping the lab listener and application workloads.")
    app.compose("stop", "lab-lb")
    app.compose("stop", *workloads, timeout=420)
    remaining = set(app.compose("ps", "--status", "running", "--services").splitlines())
    if remaining != keep | {"second-" + name for name in keep}:
        raise RuntimeError("Check the remaining application services before stopping data.")
    logging.info("Stopping ClickHouse before its staging routers and Kafka.")
    app.lab.compose("stop", "-t", "120", *servers, timeout=270)
    app.lab.compose("stop", "-t", "45", *routers, timeout=105)
    app.lab.compose("stop", *kafka, timeout=300)
    logging.info("Stopping Temporal and object storage before PostgreSQL.")
    app.lab.compose("stop", "-t", "75", "temporal", "seaweedfs", "seaweedfs-postgres-router", timeout=260)
    subprocess.run(
        ["docker", "stop", "--signal", "SIGTERM", "--timeout", "90", postgres],
        check=True,
        timeout=105,
        stdout=subprocess.DEVNULL,
    )
    app.lab.compose("stop", timeout=180)
    if app.lab.compose("ps", "-q").strip():
        raise RuntimeError("Check the data services before stopping the last coordination members.")
    app.compose("stop", timeout=180)
    check_shutdown(app.lab.compose("ps", "--all", "--format", EXIT_FORMAT), set(data))
    check_shutdown(
        app.compose("ps", "--all", "--format", EXIT_FORMAT), set(workloads) | remaining | {"lab-lb"}, application=True
    )
    logging.info("Stopped both compact projects. Kept the containers and volumes.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--subnet")
    parser.add_argument("--app-subnet")
    parser.add_argument("--stop", action="store_true", help="Stop a healthy compact lab and keep its volumes.")
    parser.add_argument("--brokers", type=int, choices=(1, 3), default=1)
    parser.add_argument("--replicas", type=int, choices=(1, 2), default=2)
    parser.add_argument(
        "--bootstrap",
        action="store_true",
        help="Start fresh isolated projects using locally cached images and initialize all schemas.",
    )
    parser.add_argument("--geoip", type=Path, help="Read GeoLite2-City.mmdb for a fresh lab.")
    args = parser.parse_args()
    if args.bootstrap != (args.geoip is not None):
        parser.error("Use --bootstrap and --geoip together.")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    directory = args.directory.resolve()
    if args.stop:
        if args.bootstrap or args.subnet or args.app_subnet:
            parser.error("Use --stop only with the project and directory of a running lab.")
        stop_lab(directory, args.project)
        return
    if not args.subnet or not args.app_subnet:
        parser.error("Specify both --subnet and --app-subnet for a new lab.")
    render(directory, args.project, args.subnet, args.app_subnet, args.brokers, args.replicas)
    if args.bootstrap:
        bootstrap(directory, args.project, args.geoip)


if __name__ == "__main__":
    main()

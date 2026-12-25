"""Validate the disposable compact lab before starting a synthetic drill."""

import re
import json
import ipaddress
import subprocess
from pathlib import Path
from uuid import uuid4

from tools.self_managed_deploy.app_lab import numbered_project
from tools.self_managed_deploy.app_probe import AppProbe, host_services
from tools.self_managed_deploy.cluster_lab import lab_router_addresses
from tools.self_managed_deploy.cluster_probe import Lab
from tools.self_managed_deploy.compact import endpoint_layout
from tools.self_managed_deploy.compact_health import CompactChecks
from tools.self_managed_deploy.compact_lab import lab_data
from tools.self_managed_deploy.data_services import render_data_node_compose


def validate_projects(directory: Path, project: str) -> tuple[dict, dict, dict]:
    if not re.fullmatch(r"posthog-cluster-lab[1-9][0-9]*", project) or directory.stat().st_mode & 0o077:
        raise ValueError("Use a numbered test project and a private lab directory.")
    cluster, endpoints, data, app = [
        json.loads((directory / name).read_bytes())
        for name in ("cluster.json", "endpoints.json", "compose.json", "app.json")
    ]
    if data != lab_data(cluster, endpoints, project) or app["name"] != numbered_project(project):
        raise ValueError("Use a matching pair of generated compact lab projects.")
    if app["networks"]["default"] != {"external": True, "name": project + "_default"} or any(
        name != "default" and (net.get("external") or net.get("name") or net.get("internal") is not True)
        for name, net in app["networks"].items()
    ):
        raise ValueError("Keep both projects on isolated lab networks.")
    if any(v for v in app["volumes"].values()):
        raise ValueError("Use project-scoped lab volumes.")
    for name, service in app["services"].items():
        if (
            service.get("ports")
            or service.get("privileged")
            or service.get("container_name")
            or service.get("network_mode") not in (None, "service:app-vpc", "service:second-app-vpc")
        ):
            raise ValueError(f"Unexpected lab networking for {name}.")
    for prefix in ("", "second-"):
        if app["services"][prefix + "web"]["environment"].get("SITE_URL") != "https://lab.example.com":
            raise ValueError("Use the private application origin.")
    return cluster, endpoints, app


class CompactData(Lab):
    def __init__(self, directory: Path, project: str, docker: list[str], cluster: dict, endpoints: dict):
        self.directory = directory
        self.docker = [
            *docker,
            "compose",
            "--progress",
            "quiet",
            "--profile",
            "temporal",
            "-p",
            project,
            "-f",
            str(directory / "compose.json"),
        ]
        layout = endpoint_layout(endpoints, cluster)
        if layout is None:
            raise ValueError("Use a generated compact layout.")
        self.layout = layout
        self.brokers = layout.endpoints["kafka_hosts"]
        self.probe_node = 1
        self.kraft = True
        self.replicas = {node["name"] for node in layout.shards[0]}
        self.checks: dict[str, CompactChecks] = {}
        for node in layout.addresses:
            config = render_data_node_compose(cluster, node, endpoints)
            role = "clickhouse" if node in self.replicas else node
            services = {name: spec for name, spec in config["services"].items() if spec.get("profiles") != ["init"]}
            check = CompactChecks(self.docker, services, config.get("configs", {}), role, layout)
            if role == "clickhouse":
                check.suffix = "-" + node.removeprefix("ch-")
                if check.reader_hosts:
                    check.reader_hosts = set(lab_router_addresses(endpoints).values())
                if check.cohort_hosts:
                    check.cohort_hosts = set(lab_router_addresses(endpoints).values())
            self.checks[node] = check

    def compose(self, *args: str, data: str | None = None, timeout: int = 90) -> str:
        if args[:2] == ("exec", "-T"):
            names = {
                "postgresql-1": "postgresql",
                "etcd-1": "etcd",
                "kafka-broker-1": "kafka-broker",
                "kafka-client-1": "kafka-client",
                "kafka-client-2": "kafka-client",
            }
            args = (*args[:2], names.get(args[2], args[2]), *args[3:])
        return super().compose(*args, data=data, timeout=timeout)


def check_isolation(
    docker: list[str], project: str, directory: Path, filename: str, network: str, expected: set[str]
) -> dict:
    ids = subprocess.check_output(
        [*docker, "ps", "--no-trunc", "-q", "--filter", f"label=com.docker.compose.project={project}"],
        text=True,
        timeout=30,
    ).split()
    if not ids or len(ids) != len(expected):
        raise RuntimeError(f"Check the running service count in {project}.")
    containers = json.loads(subprocess.check_output([*docker, "inspect", *ids], timeout=60))
    found = {}
    networks = set()
    for container in containers:
        labels = container["Config"]["Labels"]
        service = labels.get("com.docker.compose.service")
        host = container["HostConfig"]
        if (
            labels.get("com.docker.compose.project") != project
            or labels.get("com.docker.compose.project.config_files") != str(directory / filename)
            or service not in expected
            or service in found
            or host.get("Privileged")
            or host.get("PortBindings")
            or host["NetworkMode"] == "host"
            or container["State"].get("Health", {}).get("Status", "healthy") != "healthy"
        ):
            raise ValueError(f"Unexpected or unhealthy container for {project}.")
        found[service] = container
        networks.update(container["NetworkSettings"]["Networks"])
        for mount in container["Mounts"]:
            if mount["Type"] != "volume":
                continue
            volume = mount["Name"]
            if not (volume.startswith(project + "_") or re.fullmatch("[a-f0-9]{64}", volume)):
                raise ValueError("Unexpected named volume in the compact lab.")
            attached = subprocess.check_output(
                [*docker, "ps", "-aq", "--no-trunc", "--filter", f"volume={volume}"], text=True, timeout=15
            ).split()
            if container["Id"] not in attached or not set(attached) <= set(ids):
                raise ValueError("The test lab is sharing a persistent volume.")
    if network not in networks:
        raise ValueError("Missing the shared lab network.")
    for net in json.loads(subprocess.check_output([*docker, "network", "inspect", *networks], timeout=30)):
        if not net["Internal"] or (net["Name"] != network and not net["Name"].startswith(project + "_")):
            raise ValueError("The test lab has external connectivity.")
    return found


class CompactApp(AppProbe):
    app_groups = CompactChecks.app_groups

    def __init__(self, directory: Path, project: str, sudo: bool):
        from tools.self_managed_deploy.pilot_smoke import Pilot

        directory = directory.resolve()
        cluster, endpoints, app = validate_projects(directory, project)
        self.sudo = sudo
        self.docker = ["sudo", "-n", "docker"] if sudo else ["docker"]
        self.lab = CompactData(directory, project, self.docker, cluster, endpoints)
        self.hosts = (1,)
        self.network = project + "_default"
        self.project = app["name"]
        self.first = host_services(app)
        self.node_processors = sorted(
            name
            for name, spec in app["services"].items()
            if not spec.get("profiles") and spec.get("image") == "private-posthog-node:local"
        )
        self.app = [
            *self.docker,
            "compose",
            "--progress",
            "quiet",
            "--parallel",
            "8",
            "-p",
            self.project,
            "-f",
            str(directory / "app.json"),
        ]
        active = {s for s, c in app["services"].items() if not c.get("profiles")}
        data = set(self.lab.compose("config", "--services").splitlines())
        check_isolation(self.docker, project, directory, "compose.json", self.network, data)
        running = check_isolation(self.docker, self.project, directory, "app.json", self.network, active)
        self.origins = {}
        for host, proxy in (("app-1", "proxy"), ("app-2", "second-proxy")):
            ip = running[proxy]["NetworkSettings"]["Networks"][self.project + "_origin"]["IPAddress"]
            if ip != app["services"][proxy]["networks"]["origin"]["ipv4_address"]:
                raise ValueError("The lab origin differs from its assigned address.")
            self.origins[host] = ip
        address = ipaddress.IPv4Address(running["lab-lb"]["NetworkSettings"]["Networks"][self.network]["IPAddress"])
        cert = self.compose("exec", "-T", "lab-lb", "cat", "/data/caddy/pki/authorities/local/root.crt")
        ca = directory / "lab-ca.pem"
        if ca.exists():
            if ca.read_text() != cert:
                raise ValueError("The lab CA changed. Check the load balancer volume.")
        else:
            with ca.open("x") as stream:
                stream.write(cert)
        self.pilot = Pilot(directory, address)
        self.guest = Pilot(directory, address)
        self.sdk_client = Pilot(directory, address)
        self.marker = uuid4()
        self.team = 0

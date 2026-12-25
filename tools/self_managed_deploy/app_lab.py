"""Run the application against a replicated cluster lab on an internal network."""

import os
import re
import json
import secrets
import argparse
import ipaddress
import subprocess
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.chat_fixture import MODEL
from tools.self_managed_deploy.cluster_lab import lab_cluster, lab_router_addresses
from tools.self_managed_deploy.compact import endpoint_layout
from tools.self_managed_deploy.compose_config import bound_container_logs, pin_inline_configs
from tools.self_managed_deploy.data_services import REPOSITORY_ROOT, render_data_node_compose
from tools.self_managed_deploy.env_config import write_app_env
from tools.self_managed_deploy.ingress import (
    CAPTURE_HEALTH_PATH,
    EVENT_EXCLUSIONS,
    EVENT_PATHS,
    ORIGIN_HEALTH_PATH,
    WEB_HEALTH_PATH,
)
from tools.self_managed_deploy.operations import build_targets
from tools.self_managed_deploy.renderer import render_multihost_compose
from tools.self_managed_deploy.subscription_lab import add_subscription_fixture

DOMAIN = "lab.example.com"
APP_PROJECT = "posthog-app-lab"
DEFAULT_APP_SUBNET = ipaddress.IPv4Network("172.27.244.0/24")


def numbered_project(data_project: str) -> str:
    match = re.fullmatch(r"posthog-cluster-lab([0-9]+)", data_project)
    if not match:
        raise ValueError("Use a numbered data project for a separate application subnet.")
    return APP_PROJECT + match.group(1)


def _attach_second_host(app: dict[str, Any], second: dict[str, Any]) -> None:
    service_names = set(second["services"])

    def reference(match: re.Match[str]) -> str:
        name = match.group()
        return "second-" + name if name in service_names else name

    for name, network in second["networks"].items():
        if name in {"default", "origin"}:
            continue
        network.pop("name", None)
        app["networks"]["second-" + name] = network
    for name in second.get("volumes", {}):
        app["volumes"]["second-" + name] = {}
    for name, service in second["services"].items():
        if service.get("network_mode") == "service:app-vpc":
            service["network_mode"] = "service:second-app-vpc"
        for index, item in enumerate(service.get("volumes", [])):
            if isinstance(item, str) and item.split(":")[0] in second.get("volumes", {}):
                service["volumes"][index] = "second-" + item
        if "depends_on" in service:
            service["depends_on"] = {"second-" + key: value for key, value in service["depends_on"].items()}
        if "networks" in service:
            service["networks"] = {
                key if key in {"default", "origin"} else "second-" + key: value
                for key, value in service["networks"].items()
            }
        if name == "proxy":
            service["networks"]["origin"] = {"aliases": ["second-origin"]}
        for mount in service.get("volumes", []):
            if isinstance(mount, dict) and mount.get("type") == "volume" and mount.get("source"):
                mount["source"] = "second-" + mount["source"]
        env = service.get("environment", {})
        for key, value in env.items():
            if not isinstance(value, str):
                continue
            if key.endswith(("_HOST", "_ADDRESS")) or key == "PGHOST":
                if value in service_names:
                    env[key] = "second-" + value
                    continue
            if key in {"CADDYFILE", "WORKER_ADDRESSES", "ETCD_ENDPOINTS"} or key.endswith(
                ("_URL", "_ADDR", "_ENDPOINT", "_ADDRESS", "_HOST")
            ):
                env[key] = re.sub(r"(?<![\w.-])[a-z][a-z0-9-]*(?=:\d+)", reference, value)
        app["services"]["second-" + name] = service


def _load_balancer(dual: bool) -> str:
    backends = "app-origin:80 second-origin:80" if dual else "app-origin:80"
    return f"""https://{DOMAIN} {{
    tls internal
    reverse_proxy {backends} {{
        lb_policy round_robin
        lb_try_duration 3s
        health_uri {ORIGIN_HEALTH_PATH}
        health_fails 4
        health_headers {{
            Host {DOMAIN}
            X-Forwarded-Proto https
        }}
        health_interval 3s
        health_timeout 2s
        fail_duration 5s
        max_fails 1
        header_down X-Lab-Upstream {{http.reverse_proxy.upstream.hostport}}
    }}
}}
"""


def compact_balancer(only: str | None = None) -> str:
    if only not in (None, "app-1", "app-2"):
        raise ValueError("Choose one lab origin to serve traffic.")
    origins = {"app-1": "app", "app-2": "second"}
    active = [origins[only]] if only else list(origins.values())

    def backend(names: str, path: str) -> str:
        return f"""reverse_proxy {names} {{
            lb_policy round_robin
            lb_try_duration 2s
            health_uri {path}
            health_status 200
            health_fails 2
            health_passes 2
            health_headers {{
                Host {DOMAIN}
                X-Forwarded-Proto https
            }}
            health_interval {5 if path == CAPTURE_HEALTH_PATH else 2}s
            health_timeout 2s
            fail_duration 4s
            max_fails 1
            header_down X-Lab-Upstream {{http.reverse_proxy.upstream.hostport}}
        }}"""

    return f"""https://{DOMAIN} {{
    tls internal
    @events {{
        path {" ".join(EVENT_PATHS)}
        not path {" ".join(EVENT_EXCLUSIONS)}
    }}
    handle @events {{
        {backend(" ".join(f"{host}-events:80" for host in active), CAPTURE_HEALTH_PATH)}
    }}
    handle {{
        {backend(" ".join(f"{host}-origin:80" for host in active), WEB_HEALTH_PATH)}
    }}
}}
"""


def add_report_routes(app: dict[str, Any]) -> None:
    services = app["services"]
    if not re.fullmatch(r"posthog-app-lab[0-9]*", app.get("name", "")):
        raise ValueError("Report routes require the disposable application lab.")
    for prefix in ("", "second-") if "second-web" in services else ("",):
        name = prefix + "browserless"
        browser = services.get(name, {})
        network = app["networks"].get(name, {})
        if (
            network.get("internal") is not True
            or network.get("external")
            or set(browser.get("networks", {})) != {name}
            or browser.get("network_mode")
            or browser.get("ports")
        ):
            raise ValueError(f"Keep {name} on its own internal network for lab exports.")
        services["lab-lb"]["networks"][name] = {"aliases": [DOMAIN]}


def _validate_lab(endpoints: dict[str, Any], data_project: str) -> None:
    if not re.fullmatch(r"posthog-cluster-lab[0-9]*", data_project) or endpoints.get("domain") != DOMAIN:
        raise ValueError("Use only a disposable cluster lab and its generated credentials.")
    if endpoints.get("service_environment_overrides"):
        raise ValueError("Service overrides are disabled in this test.")


def _application(
    config: dict[str, Any],
    endpoints: dict[str, Any],
    directory: Path,
    node: str,
    network: ipaddress.IPv4Network = DEFAULT_APP_SUBNET,
) -> dict[str, Any]:
    ingress = f"{network[0 if node == 'app-1' else 16]}/29"
    return render_multihost_compose(
        config,
        {**endpoints, "ingress_network": ingress, "trusted_proxy_cidrs": [f"{network[10]}/32"]},
        "lb",
        node_name=node,
        build_context=str(REPOSITORY_ROOT),
        geoip_directory=directory / "share",
    )


def build_manifest(
    config: dict[str, Any], endpoints: dict[str, Any], directory: Path, data_project: str, data: dict[str, Any]
) -> dict[str, Any]:
    _validate_lab(endpoints, data_project)
    services = _application(config, endpoints, directory, "app-1")["services"]
    available = {**services, **{f"data-{name}": service for name, service in data["services"].items()}}
    return {
        "name": "posthog-lab-builds",
        "services": {
            name: {"image": available[name]["image"], "build": available[name]["build"], "profiles": ["init"]}
            for name in build_targets(available)
        },
    }


def prepare_app(
    config: dict[str, Any],
    endpoints: dict[str, Any],
    directory: Path,
    data_project: str,
    *,
    cached_workers: bool,
    exercise_restarts: bool = False,
    dual_app: bool = False,
    chat_fixture: bool = False,
    subscription_fixture: bool = False,
    report_export: bool = False,
    app_subnet: str | None = None,
) -> dict[str, Any]:
    _validate_lab(endpoints, data_project)
    network = DEFAULT_APP_SUBNET if app_subnet is None else ipaddress.IPv4Network(app_subnet)
    if (
        not network.is_private
        or network.prefixlen != 24
        or network.is_loopback
        or network.is_link_local
        or network.is_reserved
        or network.is_unspecified
    ):
        raise ValueError("Use a dedicated private IPv4 /24 for the application lab.")
    if any(ipaddress.IPv4Address(address) in network for address in endpoints["app_addresses"].values()):
        raise ValueError("Choose separate application and data subnets for the lab.")
    project = APP_PROJECT if app_subnet is None else numbered_project(data_project)
    if subscription_fixture and (not dual_app or not chat_fixture or "smtp" in endpoints):
        raise ValueError("For the subscription fixture use --dual-app and --chat-fixture without an SMTP account.")
    app = _host(config, endpoints, directory, data_project, cached_workers, exercise_restarts, "app-1", network)
    if dual_app:
        second = _host(config, endpoints, directory, data_project, cached_workers, exercise_restarts, "app-2", network)
        _attach_second_host(app, second)
    services = app["services"]
    if chat_fixture:
        app["configs"]["chat-fixture"] = {"file": str(Path(__file__).resolve().with_name("chat_fixture.py"))}
        for prefix in ("", "second-") if dual_app else ("",):
            token = secrets.token_hex(32)
            name = prefix + "lab-chat"
            web = services[prefix + "web"]
            services[name] = {
                "image": web["image"],
                "pull_policy": "never",
                "entrypoint": ["python", "-I", "-B", "/chat_fixture.py"],
                "init": True,
                "read_only": True,
                "cap_drop": ["ALL"],
                "security_opt": ["no-new-privileges"],
                "mem_limit": "128m",
                "configs": [{"source": "chat-fixture", "target": "/chat_fixture.py"}],
                "environment": {"LAB_CHAT_TOKEN": token},
            }
            web["environment"].update(
                AI_GATEWAY_URL=f"http://{name}:8080/v1",
                AI_GATEWAY_API_KEY=token,
                SELF_MANAGED_AI_MODEL=MODEL,
                SELF_MANAGED_AI_PROVIDER="fixture",
            )
            web.setdefault("depends_on", {})[name] = {"condition": "service_started"}
    if endpoint_layout(endpoints):
        if not dual_app:
            raise ValueError("Use both application hosts for the compact lab.")
        for index, prefix in enumerate(("", "second-"), 11):
            origin = services[prefix + "proxy"]["networks"]["origin"]
            origin["ipv4_address"] = str(network[index])
            origin["aliases"].append((prefix or "app-") + "events")
        app["configs"]["lab-lb"] = {"content": compact_balancer()}
    else:
        app["configs"]["lab-lb"] = {"content": _load_balancer(dual_app)}
    services["lab-lb"] = {
        "image": services["proxy"]["image"],
        "pull_policy": "never",
        "networks": {"origin": {"ipv4_address": str(network[10])}, "default": {"aliases": [DOMAIN]}},
        "configs": [{"source": "lab-lb", "target": "/etc/caddy/Caddyfile"}],
        "volumes": ["lab-ca:/data"],
    }
    app.setdefault("volumes", {})["lab-ca"] = {}
    app["name"] = project
    if report_export:
        add_report_routes(app)
    if subscription_fixture:
        add_subscription_fixture(app)
    bound_container_logs(app)
    pin_inline_configs(app)
    return app


def _host(
    config: dict[str, Any],
    endpoints: dict[str, Any],
    directory: Path,
    data_project: str,
    cached_workers: bool,
    exercise_restarts: bool,
    node: str,
    subnet: ipaddress.IPv4Network,
) -> dict[str, Any]:
    app = _application(config, endpoints, directory, node, subnet)
    services = app["services"]
    # The data lab owns the name clickhouse-router for its standalone migration checks.
    services["app-clickhouse-router"] = services.pop("clickhouse-router")
    if "snuffle" in services or "cohort-seeder" in services:
        services["app-clickhouse-router"]["networks"] = {
            "default": {"ipv4_address": lab_router_addresses(endpoints)[node]}
        }
    if "capture-standby" in services:
        proxy = services["proxy"]["environment"]
        route = "reverse_proxy capture:3000 capture-standby:3000 {"
        proxy["CADDYFILE"] = proxy["CADDYFILE"].replace(
            route, route + "\n            header_down X-Lab-Capture {http.reverse_proxy.upstream.hostport}"
        )
    members = {}
    if endpoint_layout(endpoints):
        for name in ("etcd", "zookeeper"):
            members[name] = services.pop(name)
            if (
                members[name].pop("network_mode") != "host"
                or members[name].get("ports")
                or members[name].get("privileged")
            ):
                raise ValueError("Unexpected coordination service configuration.")
    services["personhog-leader"]["networks"]["default"] = {"ipv4_address": endpoints["app_addresses"][node]}
    for name, service in services.items():
        if service.get("network_mode") or service.get("privileged"):
            raise ValueError(f"Expected an unprivileged container on a lab network for {name}.")
        dependencies = service.get("depends_on", {})
        if "clickhouse-router" in dependencies:
            dependencies["app-clickhouse-router"] = dependencies.pop("clickhouse-router")
        env = service.get("environment", {})
        for key, value in env.items():
            if value == "clickhouse-router":
                env[key] = "app-clickhouse-router"
            elif key == "CH_ADDR" and value == "clickhouse-router:9000":
                env[key] = "app-clickhouse-router:9000"
        service.pop("ports", None)
        build = service.pop("build", None)
        service["pull_policy"] = "never"
        if not exercise_restarts or service.get("profiles"):
            service["restart"] = "no"
        if cached_workers:
            if service["image"] == "private-posthog-node:local":
                service["image"] = config["services"]["ingestion-logs"]["image"]
            elif name == "flags-cache-builder":
                service["profiles"] = ["source"]
            elif name == "behavioral-cohorts-migrate":
                service["image"] = config["services"]["cyclotron-node-migrate"]["image"]
            elif name == "cyclotron-node-migrate" or (
                name not in {"personhog-replica", "cohort-event-shuffler", "cohort-stream-processor", "cohort-seeder"}
                and isinstance(build, dict)
                and build.get("args", {}).get("BIN")
            ):
                source = "capture" if name == "capture-standby" else name
                service["image"] = config["services"][source]["image"]
    if members:
        members["zookeeper"]["environment"]["JVMFLAGS"] = "-Xms64m -Xmx256m"
        services.update(members)
        address = endpoints["app_addresses"][node]
        alias = "personhog-leader" if node == "app-1" else "second-personhog-leader"
        services["app-vpc"] = {
            "image": "redis:7.2-alpine",
            "entrypoint": ["sleep", "2147483647"],
            "init": True,
            "networks": {"default": {"ipv4_address": address, "aliases": [alias]}},
            "pull_policy": "never",
        }
        for name in ("etcd", "zookeeper", "personhog-leader"):
            services[name].pop("networks", None)
            services[name]["network_mode"] = "service:app-vpc"
            services[name]["pull_policy"] = "never"
    for network in app["networks"].values():
        network["internal"] = True
    app["networks"]["default"] = {"external": True, "name": f"{data_project}_default"}
    app["networks"]["origin"] = {"internal": True, "ipam": {"config": [{"subnet": f"{subnet[8]}/29"}]}}
    services["proxy"]["networks"]["origin"] = {"aliases": ["app-origin"]}
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--data-project", default="posthog-cluster-lab")
    parser.add_argument(
        "--app-subnet", help="Give a numbered lab its own Compose project and a private /24 for its proxies."
    )
    parser.add_argument(
        "--build-manifest",
        action="store_true",
        help="Write only builds.json with one build per local image for the application and data services.",
    )
    parser.add_argument(
        "--cached-workers",
        action="store_true",
        help="Use cached Node and Rust workers except the PersonHog replica. Skip the cache builder.",
    )
    parser.add_argument(
        "--exercise-restarts", action="store_true", help="Keep worker restart policies during lab failover tests."
    )
    parser.add_argument(
        "--dual-app", action="store_true", help="Add a second application stack behind the internal load balancer."
    )
    parser.add_argument(
        "--chat-fixture", action="store_true", help="Run a local model that accepts only synthetic lab prompts."
    )
    parser.add_argument(
        "--subscription-fixture", action="store_true", help="Capture test subscriptions in isolated TLS mailboxes."
    )
    parser.add_argument(
        "--report-export",
        action="store_true",
        help="Let each isolated lab browser reach the lab load balancer by its HTTPS name.",
    )
    args = parser.parse_args()
    if args.build_manifest and (
        args.cached_workers
        or args.exercise_restarts
        or args.dual_app
        or args.chat_fixture
        or args.subscription_fixture
        or args.report_export
        or args.app_subnet
    ):
        parser.error("Use --build-manifest separately from runtime options.")
    directory = args.directory.resolve()
    if directory.is_relative_to(REPOSITORY_ROOT) or directory.stat().st_mode & 0o077:
        parser.error("Use a private lab directory outside the source tree.")
    data = json.loads((directory / "compose.json").read_text())
    network = data["networks"]["default"]
    if not network.get("internal") or "postgresql-3" not in data["services"]:
        parser.error("Render a cluster lab with --with-state first.")
    endpoint_file = directory / "endpoints.json"
    if endpoint_file.stat().st_mode & 0o077:
        parser.error("Keep the lab credentials private.")
    endpoints = json.loads(endpoint_file.read_text())
    cluster = lab_cluster(network["ipam"]["config"][0]["subnet"])
    if "kafka-broker-1" in data["services"]:
        cluster["kafka_backend"] = "apache"
    endpoints["app_addresses"] = cluster["app_addresses"]
    data_node = render_data_node_compose(cluster, "node-1", endpoints)
    env = directory / "app.env"
    if not env.exists():
        write_app_env(endpoints, "local", env)
    if env.stat().st_mode & 0o077:
        parser.error("Keep app.env private.")
    config = subprocess.run(
        [
            "docker",
            "compose",
            "-p",
            APP_PROJECT if args.app_subnet is None else numbered_project(args.data_project),
            "--env-file",
            str(env),
            "-f",
            str(REPOSITORY_ROOT / "docker-compose.hobby.yml"),
            "config",
            "--format",
            "json",
        ],
        cwd=REPOSITORY_ROOT,
        check=True,
        stdout=subprocess.PIPE,
    )
    if args.build_manifest:
        plan = build_manifest(json.loads(config.stdout), endpoints, directory, args.data_project, data_node)
        with os.fdopen(os.open(directory / "builds.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
            json.dump(plan, output, indent=2)
        return
    app = prepare_app(
        json.loads(config.stdout),
        endpoints,
        directory,
        args.data_project,
        cached_workers=args.cached_workers,
        exercise_restarts=args.exercise_restarts,
        dual_app=args.dual_app,
        chat_fixture=args.chat_fixture,
        subscription_fixture=args.subscription_fixture,
        report_export=args.report_export,
        app_subnet=args.app_subnet,
    )
    (directory / "share").mkdir(mode=0o755, exist_ok=True)
    with os.fdopen(os.open(directory / "app.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
        json.dump(app, output, indent=2)


if __name__ == "__main__":
    main()

import os
import json
import base64
import secrets
import argparse
import subprocess
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.compose_config import bound_container_logs
from tools.self_managed_deploy.env_config import generate_oidc_key, read_ai_config
from tools.self_managed_deploy.renderer import (
    DEFAULT_INGRESS_NETWORK,
    _configure_private_ai,
    _configure_proxy_network,
    _normalize_repository_paths,
    _remove_compose_mounts,
)

ROOT = Path(__file__).resolve().parents[2]
PILOT_PORT = 18080
APP_IMAGE = "private-posthog-app:local"


def init_environment(path: Path) -> None:
    values = {
        "POSTHOG_SECRET": secrets.token_hex(48),
        "OIDC_RSA_PRIVATE_KEY": generate_oidc_key(),
        "BATCH_EXPORTS_ENABLED": "true",
        "ENCRYPTION_SALT_KEYS": secrets.token_hex(16),
        "CDP_SEALED_STATE_KEYS": base64.b64encode(secrets.token_bytes(24)).decode(),
        "BROWSERLESS_SECRET": secrets.token_hex(32),
        "INTERNAL_REQUEST_TOKEN": secrets.token_hex(32),
        "RECORDING_API_JWT_SECRET": secrets.token_hex(32),
        "DOMAIN": f"localhost:{PILOT_PORT}",
        "TLS_BLOCK": "",
        "CADDY_TLS_BLOCK": "",
        "CADDY_HOST": ":80",
        "REGISTRY_URL": "private-posthog-app",
        "POSTHOG_APP_TAG": "local",
        "OPT_OUT_CAPTURE": "1",
    }
    for prefix in ("OBJECT_STORAGE", "OBJECT_STORAGE_REPLAY", "OBJECT_STORAGE_CYMBAL"):
        values[f"{prefix}_ACCESS_KEY_ID"] = secrets.token_hex(16)
        values[f"{prefix}_SECRET_ACCESS_KEY"] = secrets.token_hex(32)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
        for key, value in values.items():
            file.write(f"{key}={value}\n")


def prepare_pilot(
    config: dict[str, Any],
    directory: Path,
    ai_config: dict[str, str] | None = None,
    *,
    ingress_network: str = DEFAULT_INGRESS_NETWORK,
) -> None:
    services = config["services"]
    _normalize_repository_paths(services, str(ROOT))
    origin = f"https://localhost:{PILOT_PORT}"
    for name, service in services.items():
        service.pop("build", None)
        service.pop("ports", None)
        if service.get("network_mode") == "host":
            raise ValueError(f"Host networking is not allowed for {name}")
        for volume in service.get("volumes", []):
            if volume.get("type") == "bind" and volume.get("target") == "/share":
                volume["source"] = str(directory / "share")
        environment = service.get("environment", {})
        for key in ("SITE_URL", "OBJECT_STORAGE_PUBLIC_ENDPOINT"):
            if key in environment:
                environment[key] = origin
        if "LIVESTREAM_HOST" in environment:
            environment["LIVESTREAM_HOST"] = f"{origin}/livestream"

    for name in ("web", "worker", "temporal-django-worker"):
        service = services[name]
        service.update(image=APP_IMAGE, pull_policy="never")
        _remove_compose_mounts(service)
        service.setdefault("environment", {}).update(
            SELF_MANAGED_LOCAL_FEATURES="true",
            SELF_MANAGED_EVENTS_SINGLE_WRITE="true",
            OPT_OUT_CAPTURE="1",
            SITE_URL=origin,
        )
    services["web"]["command"] = ["./bin/docker-server"]
    services["temporal-django-worker"]["command"] = ["./bin/temporal-django-worker"]
    proxy = services["proxy"]
    proxy["ports"] = [f"127.0.0.1:{PILOT_PORT}:443"]
    if ":80 {" not in proxy["environment"]["CADDYFILE"]:
        raise ValueError("Set CADDY_HOST=:80 in the pilot environment")
    proxy["environment"]["CADDY_HOST"] = "https://localhost"
    proxy["environment"]["CADDYFILE"] = proxy["environment"]["CADDYFILE"].replace(
        ":80 {", "https://localhost {\n    tls internal", 1
    )
    _configure_proxy_network(config, ingress_network)
    if ai_config is not None:
        _configure_private_ai(services, ai_config, str(ROOT))
    bound_container_logs(config)


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare an isolated single-server test deployment.")
    parser.add_argument("action", choices=("init", "render"))
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--ai-config", type=Path)
    parser.add_argument("--ingress-network", default=DEFAULT_INGRESS_NETWORK)
    args = parser.parse_args()
    directory = args.directory.resolve()
    if directory.is_relative_to(ROOT):
        parser.error("Keep the pilot directory outside the source tree.")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    env = directory / ".env"
    if args.action == "init":
        init_environment(env)
        return
    if env.stat().st_mode & 0o077:
        parser.error("The pilot environment must be private.")
    result = subprocess.run(
        [
            "docker",
            "compose",
            "-p",
            "posthog-pilot",
            "--env-file",
            str(env),
            "-f",
            str(ROOT / "docker-compose.hobby.yml"),
            "config",
            "--format",
            "json",
        ],
        cwd=ROOT,
        check=True,
        stdout=subprocess.PIPE,
    )
    config = json.loads(result.stdout)
    prepare_pilot(
        config,
        directory,
        read_ai_config(args.ai_config) if args.ai_config else None,
        ingress_network=args.ingress_network,
    )
    with os.fdopen(os.open(directory / "compose.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
        json.dump(config, file, indent=2)


if __name__ == "__main__":
    main()

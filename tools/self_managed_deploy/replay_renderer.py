from pathlib import Path
from typing import Any

from tools.self_managed_deploy.data_services import replay_export_credentials

RENDERER = "replay-renderer"
NETWORK = "replay-rendering"
UPSTREAMS = ("recording-api", "seaweedfs-router", "temporal-router")


def configure_replay_renderer(compose: dict[str, Any], endpoints: dict[str, Any], build_context: str) -> None:
    storage = replay_export_credentials(endpoints)
    if not storage:
        return
    services = compose["services"]
    if not {*UPSTREAMS, "web", "temporal-django-worker"} <= services.keys():
        raise ValueError("Replay exports require the recording API, web, Temporal worker and storage routers.")
    recording_key = services["recording-api"].get("environment", {}).get("RECORDING_API_JWT_SECRET")
    if not recording_key or recording_key != services["temporal-django-worker"]["environment"].get(
        "RECORDING_API_JWT_SECRET"
    ):
        raise ValueError("Configure the same recording API JWT secret on the worker and recording API.")
    payload = endpoints["temporal_payload_key"]
    for name, service in services.items():
        env = service.get("environment", {})
        if name in {"web", "worker", "celery-beat", "temporal-django-worker", "migrator", "plugins"}:
            if payload in (env.get("SECRET_KEY"), env.get("RECORDING_API_JWT_SECRET")):
                raise ValueError("Use a separate encryption key for Temporal payloads.")
            service.setdefault("environment", {})["TEMPORAL_SECRET_KEY"] = f"hex:{payload}"

    compose.setdefault("networks", {})[NETWORK] = {"internal": True}
    for name in UPSTREAMS:
        services[name].setdefault("networks", {"default": None})[NETWORK] = None
    profile = Path(build_context).resolve() / "docker" / "replay-seccomp.json"
    services[RENDERER] = {
        "image": "private-posthog-replay:local",
        "pull_policy": "never",
        "build": {
            "context": build_context,
            "dockerfile": "Dockerfile.node",
            "target": "replay-renderer",
            "args": {"EE_SOURCE": "docker/oss-placeholder"},
        },
        "restart": "unless-stopped",
        "init": True,
        "user": "10001:10001",
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true", f"seccomp={profile}"],
        "tmpfs": ["/tmp:rw,nosuid,nodev,size=2g,mode=1777"],
        "pids_limit": 384,
        "cpus": 2,
        "mem_limit": "4g",
        "memswap_limit": "4g",
        "stop_grace_period": "26m",
        "networks": {NETWORK: None},
        "depends_on": {
            name: {"condition": "service_healthy" if "healthcheck" in services[name] else "service_started"}
            for name in UPSTREAMS
        },
        "environment": {
            "HOME": "/tmp",
            "XDG_CONFIG_HOME": "/tmp/config",
            "XDG_CACHE_HOME": "/tmp/cache",
            "SITE_URL": f"https://{endpoints['domain']}",
            "TEMPORAL_HOST": "temporal-router",
            "TEMPORAL_SECRET_KEY": f"hex:{payload}",
            "RECORDING_API_BASE_URL": "http://recording-api:6738",
            "VIDEO_EXPORT_OBJECT_STORAGE_ENDPOINT": "http://seaweedfs-router:8333",
            "VIDEO_EXPORT_OBJECT_STORAGE_REGION": endpoints["object_storage_region"],
            "AWS_ACCESS_KEY_ID": storage["REPLAY_EXPORT_ACCESS_KEY_ID"],
            "AWS_SECRET_ACCESS_KEY": storage["REPLAY_EXPORT_SECRET_ACCESS_KEY"],
            "AWS_EC2_METADATA_DISABLED": "true",
            "MAX_CONCURRENT_ACTIVITIES": "1",
            "MAX_IDLE_BROWSERS": "1",
            # Refuse external resources from recorded pages. The worker supplies the player and snapshots directly.
            "HTTPS_PROXY": "http://127.0.0.1:1",
        },
        "healthcheck": {
            "test": [
                "CMD",
                "node",
                "-e",
                "fetch('http://127.0.0.1:6738/_ready').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))",
            ],
            "interval": "15s",
            "start_period": "45s",
            "timeout": "5s",
            "retries": 5,
        },
    }

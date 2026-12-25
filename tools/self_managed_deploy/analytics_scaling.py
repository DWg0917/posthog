"""Scale analytics workers without restarting Kafka consumers or editing the release manifest."""

import os
import re
import sys
import time
import fcntl
import tempfile
import ipaddress
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from tools.self_managed_deploy.compact import LAYOUT_LABEL, PLACEMENT_LABEL

PROCESSOR = "ingestion-analytics-processor"
CONSUMERS = tuple(f"ingestion-analytics-{lane}-consumer" for lane in ("main", "historical", "overflow"))
DNS_ENV = {
    "WORKER_DISCOVERY_MODE": "docker-dns",
    "WORKER_SERVICE_NAME": PROCESSOR,
    "WORKER_PORT": "6738",
    "INGESTION_WORKER_GRPC_PORT": "6739",
}
MAX_PROCESSORS = 32


def configure_analytics_dns(services: dict) -> None:
    if not {PROCESSOR, *CONSUMERS} <= services.keys():
        raise ValueError("Docker DNS needs the analytics processor and all three analytics consumers.")
    processor = services[PROCESSOR]
    if (
        processor.get("container_name")
        or processor.get("ports")
        or processor.get("network_mode")
        or processor.get("environment", {}).get("INGESTION_PIPELINE") != "analytics"
    ):
        raise ValueError("Use an analytics processor on the Compose network without a fixed name or host ports.")
    for name in CONSUMERS:
        service = services[name]
        env = service["environment"]
        if (
            env.get("WORKER_ADDRESSES", f"http://{PROCESSOR}:6738") != f"http://{PROCESSOR}:6738"
            or any(env.get(key, value) != value for key, value in DNS_ENV.items())
            or env.get("INGESTION_WORKER_GRPC_PORT_OFFSET", "0") != "0"
            or env.get("BIND_PORT", "3301") != "3301"
            or env.get("EXPORT_PROMETHEUS", "true") != "true"
        ):
            raise ValueError(f"Remove conflicting worker address, port or metrics overrides on {name}.")
        env.pop("WORKER_ADDRESSES", None)
        env.update(DNS_ENV)
        service.setdefault("stop_grace_period", "75s")


def docker_dns_enabled(services: dict) -> bool:
    return all(DNS_ENV.items() <= services.get(name, {}).get("environment", {}).items() for name in CONSUMERS)


def _count(value: int) -> int:
    if not 1 <= value <= MAX_PROCESSORS:
        raise ValueError(f"Choose between 1 and {MAX_PROCESSORS} processors on this host.")
    return value


def _state_directory() -> Path:
    return Path.home() / ".local/state/posthog"


@contextmanager
def _target_file(project: str) -> Iterator[Path]:
    if not re.fullmatch(r"posthog-compact-app-[12]", project):
        raise ValueError("Use a compact application project.")
    directory = _state_directory()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink() or directory.stat().st_uid != os.geteuid() or directory.stat().st_mode & 0o077:
        raise ValueError("Use a private state directory owned by the deployment account.")
    path = directory / f"{project}.processors"
    with os.fdopen(os.open(path.with_suffix(".lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if path.is_symlink():
            raise ValueError("Use a regular processor count file.")
        yield path


def _save_count(path: Path, count: int) -> None:
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        try:
            f.write(f"{count}\n")
            f.flush()
            os.fsync(f.fileno())
            os.replace(f.name, path)
        finally:
            Path(f.name).unlink(missing_ok=True)


def _output(*args: str, timeout: int = 15) -> str:
    return subprocess.run(args, text=True, capture_output=True, check=True, timeout=timeout).stdout.strip()


def _ids(compose: list[str]) -> list[str]:
    return _output(*compose, "ps", "--all", "--quiet", PROCESSOR).split()


def _verified_addresses(compose: list[str], image: str, ids: list[str]) -> set[str]:
    if not ids:
        raise ValueError("Start the first processor and all three consumers before scaling.")
    checksum = _output(*compose, "config", "--hash", PROCESSOR).split()
    if len(checksum) != 2 or checksum[0] != PROCESSOR:
        raise ValueError("Could not identify the processor configuration.")
    digest = _output("docker", "image", "inspect", "--format", "{{.Id}}", image)
    fields = (
        '{{.Image}} {{index .Config.Labels "com.docker.compose.config-hash"}} '
        "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}} "
        "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}"
    )
    rows = _output("docker", "inspect", "--type", "container", "--format", fields, *ids)
    workers = set()
    for row in rows.splitlines():
        values = row.split()
        if len(values) != 5 or values[:4] != [digest, checksum[1], "running", "healthy"]:
            raise ValueError("Check the running processors, their health, image, network and configuration hash.")
        ip = ipaddress.IPv4Address(values[-1])
        workers.add(f"http://{ip}:6738")
    if len(workers) != len(ids):
        raise ValueError("Each processor must have a distinct IP address.")
    return workers


def _matches_pool(metrics: str, expected: set[str]) -> bool:
    seen = set()
    count = None
    for line in metrics.splitlines():
        if line.startswith("ingestion_consumer_discovery_workers "):
            count = float(line.split()[1])
        elif line.startswith("ingestion_consumer_worker_health_state{"):
            labels, _, sample = line.partition("} ")
            worker = re.search(r'\bworker="([^"]+)"', labels)
            if worker and 'state="healthy"' in labels and float(sample) == 1:
                seen.add(worker[1])
    return count == len(expected) and seen == expected


def _check_consumers(compose: list[str], workers: set[str], *, wait: int) -> None:
    deadline = time.monotonic() + wait
    while True:
        missing = []
        for consumer in CONSUMERS:
            curl = [*compose, "exec", "-T", consumer, "curl", "-fsS", "--noproxy", "*", "--max-time", "3"]
            metrics = _output(
                *curl,
                "--fail-early",
                "--output",
                "/dev/null",
                "http://127.0.0.1:3301/_readiness",
                "http://127.0.0.1:3301/metrics",
            )
            if not _matches_pool(metrics, workers):
                missing.append(consumer)
        if not missing:
            return
        if time.monotonic() >= deadline:
            raise ValueError(
                f"Expected {len(workers)} healthy workers on {', '.join(missing)}. Check DNS and readiness."
            )
        time.sleep(2)


def _scale_args(count: int) -> list[str]:
    return ["--scale", f"{PROCESSOR}={count}"]


def scale_analytics(compose: list[str], config: dict, count: int) -> None:
    _count(count)
    services = config["services"]
    labels = services.get("web", {}).get("labels", {})
    if labels.get(LAYOUT_LABEL) != "app" or not labels.get(PLACEMENT_LABEL) or not docker_dns_enabled(services):
        raise ValueError("Roll out Docker DNS on all analytics consumers on this compact app host first.")
    configure_analytics_dns(services)
    with _target_file(config["name"]) as path:
        ids = _ids(compose)
        saved = _count(int(path.read_text())) if path.exists() else 1
        # A planned reduction stops drained replicas outside Compose. The same
        # command can then verify and record the smaller live pool.
        if count < len(ids) or (count < saved and count != len(ids)):
            raise ValueError("Online scaling only adds processors. Drain the extra workers before a planned reduction.")
        image = services[PROCESSOR]["image"]
        workers = _verified_addresses(compose, image, ids)
        if count > len(ids):
            _check_consumers(compose, workers, wait=0)
            _output(
                *compose,
                "up",
                "--detach",
                "--no-deps",
                "--no-build",
                "--pull",
                "never",
                "--no-recreate",
                "--wait",
                "--wait-timeout",
                "150",
                *_scale_args(count),
                PROCESSOR,
                timeout=180,
            )
        current = _ids(compose)
        if len(current) != count or not set(ids) <= set(current):
            raise ValueError("The original processors changed or the target was missed. Check the Compose project.")
        workers = _verified_addresses(compose, image, current)
        _check_consumers(compose, workers, wait=45)
        if count != saved or not path.exists():
            _save_count(path, count)
        sys.stdout.write(
            f"{config['name']} has {count} healthy processors registered on all three analytics consumers.\n"
        )


@contextmanager
def analytics_up_args(compose: list[str], config: dict) -> Iterator[list[str]]:
    services = config["services"]
    if PROCESSOR not in services or services.get("web", {}).get("labels", {}).get(LAYOUT_LABEL) != "app":
        yield []
        return
    with _target_file(config["name"]) as path:
        count = _count(int(path.read_text())) if path.exists() else 1
        if count > 1 and not docker_dns_enabled(services):
            raise ValueError(
                "This host has multiple processors. Use a Docker DNS release or drain them before rollback."
            )
        if len(_ids(compose)) > count:
            raise ValueError("More processors exist than the saved target. Verify them with scale-analytics first.")
        yield _scale_args(count) if count > 1 else []

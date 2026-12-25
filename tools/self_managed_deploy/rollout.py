"""Roll a prebuilt Django image on one self-managed application host."""

import os
import re
import sys
import json
import stat
import time
import fcntl
import hashlib
import logging
import argparse
import tempfile
import ipaddress
import subprocess
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from tools.self_managed_deploy.identity import is_hostname
from tools.self_managed_deploy.operations import IMAGE_CHECK

logger = logging.getLogger(__name__)
IMAGE = "private-posthog-app:local"
APP_SERVICES = ("web", "worker", "temporal-django-worker", "celery-beat")
ORIGINAL = "web-ingress:8000"
JOB_LABEL = "io.posthog.rollout"
IMAGE_ID = re.compile(r"sha256:[a-f0-9]{64}")


class RolloutError(Exception):
    pass


def require(condition: object, message: str) -> None:
    if not condition:
        raise RolloutError(message)


def repoint(config: dict, address: str) -> dict:
    routes = deepcopy(config)
    count = 0

    def visit(value: object) -> None:
        nonlocal count
        if isinstance(value, dict):
            if value.get("handler") == "reverse_proxy":
                for upstream in value.get("upstreams", []):
                    if upstream.get("dial") == ORIGINAL:
                        upstream["dial"] = f"{ipaddress.IPv4Address(address)}:8000"
                        count += 1
            for item in value.values():
                visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    visit(routes)
    require(count == 3, "Expected the three web routes from the self-managed Caddy configuration.")
    return routes


def config_hash(config: dict) -> str:
    return hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()


@dataclass(frozen=True)
class Release:
    job: str
    previous: str
    candidate: str
    manifest: str
    proxy: str
    prefix: str
    address: str = ""
    phase: str = "starting"

    @property
    def name(self) -> str:
        return f"posthog-rollout-{self.job}"

    @property
    def backup(self) -> str:
        return f"private-posthog-app:previous-{self.job}"


class Rollout:
    def __init__(self, path: Path, *, second: bool, sudo: bool, drain_seconds: int):
        self.path = path.absolute()
        self.state = self.path.with_name(self.path.name + ".rollout.json")
        self.docker = ["sudo", "-n", "docker"] if sudo else ["docker"]
        self.compose = [*self.docker, "compose", "--progress", "quiet", "-f", str(self.path)]
        self.prefix = "second-" if second else ""
        self.services = [self.prefix + name for name in APP_SERVICES]
        self.web = self.prefix + "web"
        self.proxy = self.prefix + "proxy"
        self.drain_seconds = drain_seconds
        self.project = ""
        self.site = ""
        self.network = ""
        self.subnet = ipaddress.IPv4Network("127.0.0.0/8")

    @staticmethod
    def run(*args: str, data: str | None = None, timeout: int = 45) -> str:
        return subprocess.run(
            args, input=data, text=True, capture_output=True, timeout=timeout, check=True
        ).stdout.strip()

    def dc(self, *args: str, **kwargs: Any) -> str:
        return self.run(*self.compose, *args, **kwargs)

    def inspect(self, container: str) -> dict:
        return json.loads(self.run(*self.docker, "inspect", "--type", "container", container))[0]

    def image(self, name: str) -> str:
        digest = self.run(*self.docker, "image", "inspect", "--format", "{{.Id}}", name)
        require(IMAGE_ID.fullmatch(digest), "Expected a local Docker image ID.")
        return digest

    @contextmanager
    def locked_manifest(self) -> Iterator[None]:
        directory = self.path.parent.stat()
        source = self.path.lstat()
        require(
            stat.S_ISREG(source.st_mode)
            and source.st_uid == directory.st_uid == os.getuid()
            and not (source.st_mode & 0o077 or directory.st_mode & 0o022),
            "Use an owner-only app manifest in a directory only you can modify.",
        )
        with self.path.open("rb") as manifest:
            require(os.path.samestat(source, os.fstat(manifest.fileno())), "The private Compose manifest changed.")
            fcntl.flock(manifest, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield

    def load(self) -> dict:
        data = json.loads(self.dc("config", "--format", "json"))
        self.project = data["name"]
        if self.prefix:
            require(
                re.fullmatch(r"posthog-app-lab[0-9]*", self.project) and "lab-lb" in data["services"],
                "Expected the dual app lab.",
            )
        services = data["services"]
        for name in self.services:
            require(services[name]["image"] == IMAGE, "Expected all four services to use the shared local app image.")
        web = services[self.web]
        require(not web.get("ports") and web.get("command") == ["./bin/docker-server"], "Unexpected web configuration.")
        env = web["environment"]
        require(env.get("SELF_MANAGED_LOCAL_FEATURES") == "true", "Expected a self-managed deployment.")
        site = urlsplit(env["SITE_URL"])
        require(site.scheme == "https" and is_hostname(site.netloc), "Expected the application's HTTPS origin.")
        self.site = site.netloc
        ingress = self.prefix + "ingress"
        network = data["networks"][ingress]
        self.network = network["name"]
        self.subnet = ipaddress.IPv4Network(network["ipam"]["config"][0]["subnet"])
        require(
            network.get("internal") is True
            and self.subnet.is_private
            and self.subnet.prefixlen == 29
            and "web-ingress" in web["networks"][ingress]["aliases"]
            and services[self.proxy]["networks"][ingress]["ipv4_address"] == env["TRUSTED_PROXIES"],
            "Expected the isolated ingress network and trusted local Caddy address.",
        )
        return data

    def original(self) -> dict:
        return json.loads(
            self.dc(
                "exec", "-T", self.proxy, "caddy", "adapt", "--config", "/etc/caddy/Caddyfile", "--adapter", "caddyfile"
            )
        )

    def live(self) -> dict:
        return json.loads(
            self.dc("exec", "-T", self.proxy, "wget", "-T", "5", "-q", "-O", "-", "http://127.0.0.1:2019/config/")
        )

    def switch(self, expected: dict, target: dict) -> None:
        require(
            self.live() == expected,
            "Caddy changed during the rollout. Refusing to overwrite an unrelated configuration.",
        )
        self.dc("exec", "-T", self.proxy, "caddy", "reload", "--config", "-", data=json.dumps(target))
        require(self.live() == target, "Unable to verify the loaded Caddy routes.")

    def service(self, name: str) -> dict:
        ids = self.dc("ps", "--all", "--format", "json", name)
        rows = [json.loads(line) for line in ids.splitlines() if line.strip()]
        active = [
            row
            for row in rows
            if row["Service"] == name
            and "com.docker.compose.oneoff=true" not in row.get("Labels", "").lower().split(",")
        ]
        require(len(active) == 1, f"Expected a single regular container for {name}.")
        return self.inspect(active[0]["ID"])

    def running(self, *, include_proxy: bool = False) -> dict[str, dict]:
        hashes = dict(line.split() for line in self.dc("config", "--hash", "*").splitlines())
        names = [*self.services, self.proxy] if include_proxy else self.services
        containers = {}
        for name in names:
            item = self.service(name)
            labels = item["Config"]["Labels"]
            require(
                labels["com.docker.compose.project"] == self.project and labels["com.docker.compose.service"] == name,
                "Compose project mismatch.",
            )
            require(
                labels["com.docker.compose.config-hash"] == hashes[name],
                f"{name} has configuration changes. Use an image-only release.",
            )
            state = item["State"]
            require(
                state["Running"] and state.get("Health", {}).get("Status", "healthy") == "healthy",
                f"{name} is not ready.",
            )
            containers[name] = item
        return containers

    def ready(self, target: str, timeout: int = 20) -> None:
        deadline = time.monotonic() + timeout
        successes = 0
        while time.monotonic() < deadline:
            try:
                self.dc(
                    "exec",
                    "-T",
                    self.proxy,
                    "wget",
                    "-q",
                    "-T",
                    "5",
                    "-O",
                    "/dev/null",
                    "--header",
                    f"Host: {self.site}",
                    f"http://{target}:8000/_readyz?role=web",
                    timeout=10,
                )
                successes += 1
                if successes == 2:
                    return
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                successes = 0
            time.sleep(2)
        raise RolloutError("The web service did not pass two consecutive readiness probes from Caddy.")

    def plan(self) -> Release:
        data = self.load()
        running = self.running(include_proxy=True)
        images = {running[name]["Image"] for name in self.services}
        require(len(images) == 1, "The running app services use different images.")
        original = self.original()
        require(self.live() == original, "Caddy has runtime changes. Inspect the active routes first.")
        repoint(original, str(self.subnet[6]))
        self.ready("web-ingress")
        previous = images.pop()
        require(IMAGE_ID.fullmatch(previous), "Unexpected current image ID.")
        return Release(uuid4().hex, previous, self.image(IMAGE), config_hash(data), config_hash(original), self.prefix)

    def save(self, release: Release) -> Release:
        with tempfile.NamedTemporaryFile(mode="w", dir=self.path.parent, delete=False) as output:
            json.dump(asdict(release), output)
            output.flush()
            os.fsync(output.fileno())
        os.replace(output.name, self.state)
        return release

    def routes(self, release: Release) -> tuple[dict, dict]:
        require(config_hash(self.load()) == release.manifest, "The Compose manifest has changed.")
        original = self.original()
        require(config_hash(original) == release.proxy, "The original Caddyfile has changed.")
        if not release.address:
            return original, original
        require(ipaddress.IPv4Address(release.address) in self.subnet, "Unexpected temporary web address.")
        return original, repoint(original, release.address)

    def temporary(self, release: Release) -> dict | None:
        cid = self.run(
            *self.docker, "ps", "--all", "--quiet", "--no-trunc", "--filter", f"label={JOB_LABEL}={release.job}"
        )
        if not cid:
            return None
        require(re.fullmatch("[a-f0-9]{64}", cid), "Expected a unique temporary container.")
        item = self.inspect(cid)
        labels = item["Config"]["Labels"]
        require(
            item["Name"] == "/" + release.name
            and item["Image"] == release.candidate
            and labels.get("com.docker.compose.project") == self.project
            and labels.get("com.docker.compose.service") == self.web
            and labels.get("com.docker.compose.oneoff", "").lower() == "true"
            and not item["HostConfig"].get("PortBindings"),
            "The temporary container does not match this release.",
        )
        return item

    def temporary_address(self, release: Release) -> str:
        item = self.temporary(release)
        if not item or not item["State"]["Running"]:
            raise RolloutError("The temporary web process is unavailable.")
        ingress = item["NetworkSettings"]["Networks"][self.network]
        address = ipaddress.IPv4Address(ingress["IPAddress"])
        require(
            address in self.subnet
            and "web-ingress" not in (ingress.get("Aliases") or [])
            and (not release.address or str(address) == release.address),
            "The temporary web process must have its own private ingress address.",
        )
        return str(address)

    def start(self, release: Release) -> str:
        require(self.image(IMAGE) == release.candidate, "The candidate image changed.")
        if release.previous != release.candidate:
            self.run(*self.docker, "image", "tag", release.previous, release.backup)
            require(self.image(release.backup) == release.previous, "Cannot retain the previous app image.")
            logger.info("Retained the previous image as %s.", release.backup)
        self.dc(
            "run",
            "--no-deps",
            "--rm",
            "-d",
            "--pull",
            "never",
            "--name",
            release.name,
            "--label",
            f"{JOB_LABEL}={release.job}",
            self.web,
            timeout=90,
        )
        address = self.temporary_address(release)
        self.ready(address, timeout=300)
        self.run(
            *self.docker, "exec", release.name, "python", "-B", "manage.py", "shell", "-c", IMAGE_CHECK, timeout=120
        )
        require(self.temporary_address(release) == address, "The temporary web address changed.")
        return address

    def verify(self, image: str) -> None:
        previous = None
        for epoch in range(3):
            if epoch:
                time.sleep(12)
            containers = self.running()
            current = {}
            for name, item in containers.items():
                require(
                    item["Image"] == image and item["RestartCount"] == 0, f"{name} restarted or has a different image."
                )
                current[name] = (item["Id"], item["State"]["StartedAt"])
            require(previous is None or current == previous, "A service changed during release verification.")
            previous = current
        self.ready("web-ingress")

    def deploy(self, release: Release, image: str) -> None:
        require(self.image(IMAGE) == image, "The shared image tag changed during the rollout.")
        self.temporary_address(release)
        _, alternate = self.routes(release)
        require(self.live() == alternate, "Caddy is not serving the temporary web process.")
        self.dc(
            "up",
            "-d",
            "--wait",
            "--no-deps",
            "--no-build",
            "--pull",
            "never",
            "--force-recreate",
            "--timeout",
            "90",
            "--wait-timeout",
            "300",
            *self.services,
            timeout=540,
        )
        self.verify(image)
        require(self.image(IMAGE) == image, "The shared image changed while the app was starting.")

    def finish(self, release: Release) -> None:
        original, _ = self.routes(release)
        require(self.live() == original, "Keep the temporary process running until the original routes are restored.")
        self.ready("web-ingress")
        item = self.temporary(release)
        if item:
            self.run(*self.docker, "stop", "--time", "90", item["Id"], timeout=110)
        self.state.unlink()

    def recover(self) -> None:
        release = Release(**json.loads(self.state.read_text()))
        require(
            release.prefix == self.prefix
            and re.fullmatch(r"[0-9a-f]{32}", release.job)
            and IMAGE_ID.fullmatch(release.previous)
            and IMAGE_ID.fullmatch(release.candidate)
            and release.phase in {"starting", "switching", "replacing", "verified", "restored"},
            "Use the original app node and intact recovery file.",
        )
        original, alternate = self.routes(release)
        live = self.live()
        require(
            live in (original, alternate), "Caddy has unrelated changes. Keep the recovery file and inspect the routes."
        )
        if release.phase == "replacing":
            logger.warning("Restoring the previous image behind the temporary web process.")
            address = self.temporary_address(release)
            self.ready(address)
            if live == original:
                self.switch(original, alternate)
                time.sleep(self.drain_seconds)
            active = self.image(IMAGE)
            require(active in {release.previous, release.candidate}, "Another build changed the shared image tag.")
            if active != release.previous:
                require(self.image(release.backup) == release.previous, "The rollback image has changed.")
                self.run(*self.docker, "image", "tag", release.previous, IMAGE)
            self.deploy(release, release.previous)
            release = self.save(replace(release, phase="restored"))
            live = alternate
        if live != original:
            self.ready("web-ingress")
            self.switch(alternate, original)
            time.sleep(self.drain_seconds)
        self.finish(release)

    def apply(self, release: Release) -> None:
        self.save(release)
        try:
            logger.info("Starting a private web process for the candidate image.")
            address = self.start(release)
            release = self.save(replace(release, address=address, phase="switching"))
            original, alternate = self.routes(release)
            self.switch(original, alternate)
            logger.info("Caddy now routes web requests to the healthy temporary process.")
            time.sleep(self.drain_seconds)
            self.ready(address)
            release = self.save(replace(release, phase="replacing"))
            self.deploy(release, release.candidate)
            logger.info("All four app services passed the image and restart checks.")
            self.switch(alternate, original)
            time.sleep(self.drain_seconds)
            self.ready("web-ingress")
            release = self.save(replace(release, phase="verified"))
        except (Exception, KeyboardInterrupt):
            logger.warning("Release failed. Checking the recovery state.")
            self.recover()
            raise
        self.finish(release)
        logger.info("The original web routes are active. The temporary process is gone.")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose", type=Path, required=True, help="Private app Compose JSON for this host")
    parser.add_argument("--second", action="store_true", help="Select the second stack in the isolated dual app lab")
    parser.add_argument("--sudo", action="store_true", help="Use non-interactive sudo for Docker")
    parser.add_argument(
        "--drain-seconds", type=int, default=30, help="Allow existing requests to finish after each switch"
    )
    parser.add_argument(
        "--recreate", action="store_true", help="Also replace the app services when the image is unchanged"
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="Apply the prebuilt image on this host")
    mode.add_argument("--recover", action="store_true", help="Recover from an interrupted rollout on this host")
    args = parser.parse_args(argv)
    if not 1 <= args.drain_seconds <= 3600:
        parser.error("Choose a drain time from 1 to 3600 seconds.")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    rollout = Rollout(args.compose, second=args.second, sudo=args.sudo, drain_seconds=args.drain_seconds)
    try:
        with rollout.locked_manifest():
            if args.recover:
                require(rollout.state.is_file() and not rollout.state.is_symlink(), "No local recovery file found.")
                rollout.recover()
                logger.info("Recovered the app host and verified the original routes.")
                return 0
            require(not rollout.state.exists(), "An interrupted rollout needs --recover first.")
            plan = rollout.plan()
            logger.info("Checked %s. Running %s, candidate %s.", rollout.web, plan.previous, plan.candidate)
            if plan.previous == plan.candidate and not args.recreate:
                logger.info("This host already runs the candidate image.")
            elif args.apply:
                rollout.apply(plan)
            else:
                logger.info("Dry run complete. Use --apply to roll the four app services on this host.")
        return 0
    except RolloutError as error:
        message = str(error)
    except (
        OSError,
        subprocess.SubprocessError,
        KeyError,
        AttributeError,
        TypeError,
        ValueError,
        IndexError,
        KeyboardInterrupt,
    ) as error:
        message = f"App rollout failed ({type(error).__name__}). Check the local Compose services and Caddy."
    logger.error("%s", message)
    if rollout.state.exists():
        logger.error("Recovery is pending. Run this command with --recover on the same host.")
    return 1


if __name__ == "__main__":
    sys.exit(main())

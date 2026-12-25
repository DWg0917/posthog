"""Roll the three local cache router configurations with overlapping healthy instances."""

import re
import sys
import time
import logging
import argparse
import subprocess
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

from tools.self_managed_deploy.compose_config import REVISION_LABEL
from tools.self_managed_deploy.rollout import Rollout, RolloutError, config_hash, require

logger = logging.getLogger(__name__)
CACHES = ("redis", "flags-redis", "valkey")
ORIGINS = ("app-origin:80", "second-origin:80")


def route_to_peer(config: dict, *, second: bool) -> dict:
    target = deepcopy(config)
    count = 0

    def visit(node: object) -> None:
        nonlocal count
        if isinstance(node, dict):
            if "upstreams" in node:
                require(node["upstreams"] == [{"dial": name} for name in ORIGINS], "Unexpected lab upstreams.")
                node["upstreams"] = [{"dial": ORIGINS[0 if second else 1]}]
                count += 1
            for item in node.values():
                visit(item)
        elif isinstance(node, list):
            for item in node:
                visit(item)

    visit(target)
    require(count == 1, "Expected one load-balancing route in the dual app lab.")
    return target


@contextmanager
def drain_lab(rollout: Rollout, config: dict, *, apply: bool) -> Iterator[bool]:
    if "lab-lb" not in config["services"]:
        logger.info("Drain this host at the external load balancer before applying the update.")
        yield False
        return
    require(
        re.fullmatch("posthog-app-lab[0-9]*", rollout.project) and "second-web" in config["services"],
        "Expected a dual application lab.",
    )
    edge = Rollout(rollout.path, second=False, sudo=rollout.docker[0] == "sudo", drain_seconds=rollout.drain_seconds)
    edge.proxy = "lab-lb"
    original = edge.original()
    temporary = route_to_peer(original, second=bool(rollout.prefix))
    current = edge.live()
    require(current in (original, temporary), "Unexpected lab load balancer configuration.")
    if not apply:
        yield current == temporary
        return
    if current == original:
        edge.switch(original, temporary)
    try:
        time.sleep(rollout.drain_seconds)
        yield True
    except (Exception, KeyboardInterrupt):
        logger.exception("Router update interrupted. Check the peer and resume on this stack before restoring traffic.")
        raise
    edge.switch(temporary, original)
    require(edge.live() == original, "Verify the lab load balancer before continuing.")


class CacheRollout:
    def __init__(self, host: Rollout):
        self.host = host
        self.names = [f"{host.prefix}{cache}-router" for cache in CACHES]
        self.config = host.load()
        self.revisions: dict[str, str] = {}
        self.images: dict[str, str] = {}
        hashes = dict(line.split() for line in host.dc("config", "--hash", "*").splitlines())
        for cache, name in zip(CACHES, self.names, strict=True):
            service = self.config["services"][name]
            require(
                service.get("networks") == {"default": None}
                and not any(
                    service.get(key) for key in ("volumes", "ports", "privileged", "container_name", "network_mode")
                )
                and service.get("healthcheck", {}).get("test")
                and service["image"].startswith("haproxy:")
                and not service.get("cap_add")
                and not service.get("devices")
                and {item["source"] for item in service["configs"]} == {f"{cache}-haproxy", "redis-election"},
                f"Expected a scalable private cache router for {name}.",
            )
            self.revisions[name] = service["labels"][REVISION_LABEL]
            self.images[name] = host.image(service["image"])
        self.hashes = hashes

    def inventory(self) -> dict[str, dict[str, bool]]:
        rows: dict[str, dict[str, bool]] = {name: {} for name in self.names}
        ids = self.host.dc("ps", "--all", "-q", *self.names).splitlines()
        for cid in ids:
            item = self.host.inspect(cid)
            labels = item["Config"]["Labels"]
            name = labels["com.docker.compose.service"]
            require(
                name in rows
                and labels["com.docker.compose.project"] == self.host.project
                and labels.get("com.docker.compose.oneoff", "").lower() != "true"
                and item["Image"] == self.images[name]
                and item["State"]["Running"]
                and item["State"]["Health"]["Status"] == "healthy"
                and item["RestartCount"] == 0,
                "A router is unhealthy, restarted, has a different image or belongs to another project.",
            )
            rows[name][item["Id"]] = (
                labels["com.docker.compose.config-hash"] == self.hashes[name]
                and labels.get(REVISION_LABEL) == self.revisions[name]
            )
        for name, instances in rows.items():
            require(1 <= len(instances) <= 2, f"Expected one or two instances of {name}.")
        return rows

    def resize(self, names: list[str], size: int, *, preserve: bool) -> dict[str, dict[str, bool]]:
        require(config_hash(self.host.load()) == config_hash(self.config), "The app manifest changed during rollout.")
        flags = ["--no-recreate"] if preserve else []
        for name in names:
            flags.extend(["--scale", f"{name}={size}"])
        self.host.dc(
            "up",
            "--detach",
            "--no-deps",
            "--pull",
            "never",
            "--no-build",
            "--wait",
            "--wait-timeout",
            "120",
            *flags,
            *names,
            timeout=210,
        )
        return self.inventory()

    def run(self, *, apply: bool) -> None:
        before = self.inventory()
        names = [name for name, replicas in before.items() if len(replicas) != 1 or not all(replicas.values())]
        logger.info("Pending cache routers on this host: %s", ", ".join(names) or "none")
        self.host.running(include_proxy=True)
        if not names:
            with drain_lab(self.host, self.config, apply=False) as interrupted:
                if not interrupted:
                    return
                logger.info("The healthy lab stack is still drained. Use --apply to restore traffic.")
        with drain_lab(self.host, self.config, apply=apply):
            if not apply or not names:
                return
            # Preserve each current DNS endpoint until its replacement passes the writable-primary check.
            expanded = self.resize(names, 2, preserve=True)
            for name in names:
                require(
                    len(expanded[name]) == 2
                    and before[name].keys() <= expanded[name].keys()
                    and any(expanded[name].values()),
                    f"Missing a healthy candidate for {name}.",
                )
            logger.info("New routers are healthy alongside the previous instances.")
            updated = self.resize(names, 2, preserve=False)
            for name in names:
                continuous = {cid for cid, current in expanded[name].items() if current} & updated[name].keys()
                require(
                    continuous and len(updated[name]) == 2 and all(updated[name].values()),
                    f"Expected continuous service and two updated instances for {name}.",
                )
            final = self.resize(names, 1, preserve=True)
            for name in names:
                require(
                    len(final[name]) == 1 and final[name].keys() <= updated[name].keys() and all(final[name].values()),
                    f"Unexpected final router for {name}.",
                )
            self.host.running(include_proxy=True)
            logger.info("Each cache has one healthy router at the requested revision.")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose", required=True, type=Path, help="Private app manifest for one host")
    parser.add_argument("--second", action="store_true", help="Select the second stack of a dual app lab")
    parser.add_argument("--sudo", action="store_true", help="Use non-interactive sudo for Docker")
    parser.add_argument("--drain-seconds", type=int, default=15, help="Wait for in-flight lab requests to finish")
    parser.add_argument("--apply", action="store_true", help="Apply or resume the configuration change")
    args = parser.parse_args(argv)
    if not 1 <= args.drain_seconds <= 3600:
        parser.error("Choose a drain time from 1 to 3600 seconds.")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    host = Rollout(args.compose, second=args.second, sudo=args.sudo, drain_seconds=args.drain_seconds)
    try:
        with host.locked_manifest():
            require(not host.state.exists(), "Recover the interrupted application release first.")
            CacheRollout(host).run(apply=args.apply)
        return 0
    except RolloutError as error:
        message = str(error)
    except (
        OSError,
        subprocess.SubprocessError,
        KeyError,
        TypeError,
        ValueError,
        IndexError,
        KeyboardInterrupt,
    ) as error:
        message = f"Cache router rollout failed ({type(error).__name__}). Check the router health and load balancer."
    logger.error("%s", message)
    return 1


if __name__ == "__main__":
    sys.exit(main())

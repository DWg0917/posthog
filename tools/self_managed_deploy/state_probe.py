"""Test replicated state through the routers in an isolated cluster lab."""

import json
import time
import logging
import argparse
import subprocess
from pathlib import Path
from uuid import uuid4

from tools.self_managed_deploy.app_lab import APP_PROJECT, numbered_project
from tools.self_managed_deploy.cluster_health import CACHES, cache_node_ready
from tools.self_managed_deploy.cluster_probe import Lab, wait_for

logger = logging.getLogger(__name__)
NODES = (1, 2, 3)

CACHE_COMMAND = """
export REDISCLI_AUTH="$REDIS_PASSWORD" VALKEYCLI_AUTH="$REDIS_PASSWORD"
case "$1" in
    sentinel) exec "$REDIS_CLI_BIN" --raw -h "$REDIS_SENTINEL_HOST" -p "$REDIS_SENTINEL_PORT" SENTINEL get-master-addr-by-name "$REDIS_SENTINEL_NAME";;
    local) host=127.0.0.1; port=$REDIS_PORT;;
    *) host=$1; port=$REDIS_PORT;;
esac
shift
exec "$REDIS_CLI_BIN" --raw -h "$host" -p "$port" "$@"
"""


def require_lab(directory: Path, project: str) -> dict[int, str]:
    app = json.loads((directory / "app.json").read_text())
    expected_network = {"external": True, "name": f"{project}_default"}
    if (app.get("name") != APP_PROJECT and app.get("name") != numbered_project(project)) or app["networks"][
        "default"
    ] != expected_network:
        raise ValueError("Expected the app lab attached to the same data lab.")
    for svc in app["services"].values():
        if svc.get("ports") or svc.get("network_mode") or svc.get("privileged"):
            raise ValueError("Only run probes in an isolated lab.")
    data = json.loads((directory / "compose.json").read_text())
    return {n: data["services"][f"node-{n}"]["networks"]["default"]["ipv4_address"] for n in NODES}


PG_ROUTED = """
export PGPASSWORD="$POSTHOG_APP_PASSWORD" PGCONNECT_TIMEOUT=3
exec psql -X -w -qAt -v ON_ERROR_STOP=1 -U "$POSTHOG_APP_USER" -h postgres-router -p 5432 -d test_dagster -c "$1"
"""


class PostgresProbe:
    def __init__(self, lab: Lab, hosts: dict[int, str]):
        self.lab = lab
        self.hosts = hosts
        self.probe_id = uuid4().int % (2**63)
        self.client = 1

    def query(self, sql: str, *, local: int | None = None) -> str:
        command = (
            [
                "psql",
                "-X",
                "-w",
                "-qAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "postgres",
                "-p",
                "5433",
                "-d",
                "test_dagster",
                "-c",
                sql,
            ]
            if local is not None
            else ["sh", "-c", PG_ROUTED, "probe", sql]
        )
        try:
            return self.lab.compose("exec", "-T", f"postgresql-{local or self.client}", *command, timeout=9).strip()
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            return ""

    def primary(self) -> int | None:
        address = self.query("SELECT host(inet_server_addr()) WHERE NOT pg_is_in_recovery()")
        return next((node for node, host in self.hosts.items() if host == address), None)

    def healthy(self) -> bool:
        leader = self.primary()
        if not leader:
            return False
        return (
            self.query(
                "SELECT count(*) = 2 AND bool_or(sync_state IN ('sync','quorum')) FROM pg_stat_replication "
                "WHERE state = 'streaming'",
                local=leader,
            )
            == "t"
        )

    def replicated(self, expected: str) -> bool:
        return all(
            self.query(f"SELECT completed FROM lab_replication_probe WHERE probe={self.probe_id}", local=n) == expected
            for n in NODES
        )

    def exercise(self, failover: bool) -> None:
        wait_for("PostgreSQL has a primary and two streaming replicas", self.healthy, 120)
        primary = self.primary()
        if not primary:
            raise RuntimeError("The PostgreSQL primary disappeared.")
        self.client = next(n for n in NODES if n != primary)
        inserted = self.query(
            "CREATE TABLE IF NOT EXISTS lab_replication_probe (probe bigint PRIMARY KEY, completed boolean NOT NULL); "
            f"INSERT INTO lab_replication_probe VALUES ({self.probe_id}, false) RETURNING probe"
        )
        if inserted != str(self.probe_id):
            raise RuntimeError("Routed PostgreSQL write failed.")
        try:
            wait_for("PostgreSQL replicated the original write", lambda: self.replicated("f"), 60)
            if failover:
                self.failover(primary)
        finally:
            removed = self.query(f"DELETE FROM lab_replication_probe WHERE probe={self.probe_id} RETURNING probe")
            if removed != str(self.probe_id):
                logger.warning("Unable to remove the synthetic PostgreSQL row %d", self.probe_id)

    def failover(self, primary: int) -> None:
        service = f"postgresql-{primary}"
        started = time.monotonic()
        try:
            self.lab.compose("stop", "-t", "20", service)
            wait_for(
                "PostgreSQL promoted a standby and preserved the first write",
                lambda: (
                    self.primary() in set(NODES) - {primary}
                    and self.query(f"SELECT completed FROM lab_replication_probe WHERE probe={self.probe_id}") == "f"
                ),
                140,
            )
            wait_for(
                "PostgreSQL accepted a write through the same router",
                lambda: (
                    self.query(
                        f"UPDATE lab_replication_probe SET completed=true WHERE probe={self.probe_id} RETURNING completed"
                    )
                    == "t"
                ),
                90,
            )
            logger.info("Routed PostgreSQL writes recovered in %.1fs", time.monotonic() - started)
        finally:
            self.lab.compose("start", service)
        wait_for("PostgreSQL recovered both streaming replicas", self.healthy, 180)
        wait_for("PostgreSQL replicated the new write on all three nodes", lambda: self.replicated("t"), 90)


class CacheProbe:
    def __init__(self, lab: Lab, hosts: dict[int, str], role: str):
        if role not in CACHES:
            raise ValueError("Unknown lab cache")
        self.lab = lab
        self.role = role
        self.hosts = hosts
        self.router = f"{role}-router"
        self.key = f"lab:ha:{uuid4().hex}"

    def cli(self, node: int, destination: str, *args: str) -> str:
        try:
            return self.lab.compose(
                "exec", "-T", f"{self.role}-{node}", "sh", "-c", CACHE_COMMAND, "probe", destination, *args, timeout=8
            ).strip()
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            return ""

    def master(self, node: int) -> int | None:
        rows = self.cli(node, "sentinel").splitlines()
        return next((n for n, addr in self.hosts.items() if rows and rows[0] == addr), None)

    def healthy(self) -> bool:
        primary = self.master(1)
        if not primary or any(self.master(n) != primary for n in (2, 3)):
            return False
        for node in NODES:
            info = self.cli(node, "local", "INFO")
            if not cache_node_ready(info, replica_of=None if node == primary else self.hosts[primary]):
                return False
        return self.cli(primary, self.router, "PING") == "PONG"

    def verify_persistence(self) -> None:
        docker = self.lab.docker[: self.lab.docker.index("compose")]
        user = "valkey" if self.role == "valkey" else "redis"
        for node in NODES:
            service = f"{self.role}-{node}"
            container = self.lab.compose("ps", "--quiet", service).strip()
            if not container or not all(c in "0123456789abcdef" for c in container):
                raise RuntimeError(f"Expected one running container for {service}.")
            image = subprocess.check_output(
                [*docker, "inspect", "--type", "container", "--format", "{{.Image}}", container],
                text=True,
                timeout=15,
            ).strip()
            # The checker opens files for writing. Only give it a writable copy in a bounded memory filesystem.
            check = subprocess.run(
                [
                    *docker,
                    "run",
                    "--rm",
                    "--pull",
                    "never",
                    "--network",
                    "none",
                    "--read-only",
                    "--cap-drop",
                    "ALL",
                    "--security-opt",
                    "no-new-privileges",
                    "--user",
                    user,
                    "--volumes-from",
                    f"{container}:ro",
                    "--tmpfs",
                    "/check:rw,nosuid,noexec,nodev,size=256m,mode=1777",
                    "--memory",
                    "512m",
                    "--cpus",
                    "1",
                    "--entrypoint",
                    "sh",
                    image,
                    "-ec",
                    'cd /check && cp /data/appendonlydir/* . && exec "$1" ./appendonly.aof.manifest',
                    "probe",
                    f"{user}-check-aof",
                ],
                capture_output=True,
                timeout=90,
            )
            if check.returncode:
                raise RuntimeError(
                    f"Could not verify the append-only files for {service}. Check disk space, "
                    "the 256 MiB lab copy limit and the original files before stopping a node."
                )
        logger.info("Verified all three %s append-only file copies.", self.role)

    def exercise(self, failover: bool) -> None:
        wait_for(f"{self.role} primary and replicas ready", self.healthy, 75)
        primary = self.master(1)
        if not primary:
            raise RuntimeError(f"Unable to identify the {self.role} primary.")
        client = next(n for n in NODES if n != primary)

        def write(value: str) -> bool:
            return self.cli(client, self.router, "SET", self.key, value, "EX", "600") == "OK"

        def replicated(value: str) -> bool:
            return all(self.cli(n, "local", "GET", self.key) == value for n in NODES)

        wait_for(f"{self.role} accepted a routed write", lambda: write("before"), 45)
        wait_for(f"{self.role} replicated the original write", lambda: replicated("before"), 45)
        if not failover:
            return
        self.verify_persistence()
        if not self.healthy() or self.master(1) != primary:
            raise RuntimeError(f"The {self.role} topology changed during validation.")
        service = f"{self.role}-{primary}"
        started = time.monotonic()
        try:
            self.lab.compose("stop", "-t", "15", service)
            wait_for(
                f"{self.role} elected a new primary and preserved the value",
                lambda: (
                    self.master(client) in set(NODES) - {primary}
                    and self.cli(client, self.router, "GET", self.key) == "before"
                ),
                100,
            )
            wait_for(f"{self.role} accepted a new write", lambda: write("after"), 60)
            logger.info("Routed %s writes recovered in %.1fs", self.role, time.monotonic() - started)
        finally:
            self.lab.compose("start", service)
        wait_for(f"{self.role} recovered its two replicas", self.healthy)
        wait_for(f"{self.role} replicated the new write to all three nodes", lambda: replicated("after"), 60)
        self.verify_persistence()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--project", default="posthog-cluster-lab")
    parser.add_argument("--sudo", action="store_true")
    parser.add_argument(
        "--exercise-failover", action="store_true", help="Stop and restore each primary in the isolated data lab."
    )
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--cache", choices=CACHES)
    selection.add_argument("--postgres", action="store_true", help="Check only PostgreSQL.")
    args = parser.parse_args()
    lab = Lab(args.directory, args.project, args.sudo)
    hosts = require_lab(args.directory, args.project)
    if args.cache is None:
        PostgresProbe(lab, hosts).exercise(args.exercise_failover)
    if args.postgres:
        return
    for role in (args.cache,) if args.cache else CACHES:
        CacheProbe(lab, hosts, role).exercise(args.exercise_failover)


if __name__ == "__main__":
    main()

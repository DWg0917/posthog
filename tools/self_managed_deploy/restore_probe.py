"""Rehearse logical restores of a small isolated lab in disposable, offline containers."""

import os
import re
import json
import stat
import time
import shutil
import hashlib
import logging
import argparse
import tempfile
import selectors
import subprocess
from contextlib import ExitStack
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from typing import BinaryIO

from tools.self_managed_deploy.cluster_probe import REPLICA_TABLES, Lab
from tools.self_managed_deploy.state_probe import PostgresProbe, require_lab

logger = logging.getLogger(__name__)

ARCHIVE_LIMIT = 512 * 1024**2
DIGEST_LIMIT = 32 * 1024**2

PG_TABLES = (
    "posthog_user",
    "posthog_team",
    "posthog_organization",
    "django_migrations",
    "posthog_batchexportrun",
    "ee_conversation",
    "posthog_featureflag",
    "posthog_person",
    "posthog_dashboard",
    "posthog_dashboardtile",
    "posthog_dashboarditem",
)
PG_CHECK = "SET timezone='UTC'; " + " UNION ALL ".join(
    f"SELECT '{table}',count(*),md5(coalesce(string_agg(md5(row_to_json(t)::text),'' ORDER BY id),'')) "
    f"FROM public.{table} t"
    for table in PG_TABLES
)
COHORT_TABLES = {
    "_sqlx_migrations": "version",
    "cohort_membership": "id",
    "cohort_membership_sweeps": "run_id,cohort_id",
    "cohort_membership_consumer_progress": "cluster,topic,partition",
}
COHORT_CHECK = "SET timezone='UTC'; " + " UNION ALL ".join(
    f"SELECT '{table}',count(*),md5(coalesce(string_agg(md5(row_to_json(t)::text),'' ORDER BY {order}),'')) "
    f"FROM public.{table} t"
    for table, order in COHORT_TABLES.items()
)
PG_RESTORE = """
export PATH="$(pg_config --bindir):$PATH" PGHOST=/tmp PGPORT=55432 PGUSER=postgres PGDATABASE=posthog PGOPTIONS="-c timezone=UTC -c statement_timeout=150000"
initdb -D /tmp/db --auth-local=trust --auth-host=reject --no-sync --locale=C.UTF-8 -U postgres >/dev/null
pg_ctl -D /tmp/db -l /tmp/pg.log -o "-c listen_addresses= -k /tmp -p 55432 -c shared_buffers=64MB" -w start >/dev/null
trap 'pg_ctl -D /tmp/db -m fast -w stop >/dev/null' EXIT
createdb posthog
pg_restore --no-owner --no-acl --exit-on-error --single-transaction -d posthog
psql -X -qAt -w -v ON_ERROR_STOP=1 -c "$1"
"""
CH_CHECK = "SELECT hex(SHA256(toJSONString(tuple(*)))) AS digest FROM {} ORDER BY digest FORMAT TSV"
CH_RESTORE = (
    "CREATE TABLE restored ENGINE=MergeTree ORDER BY (team_id,uuid) AS SELECT * FROM file('stdin',Native);"
    + CH_CHECK.format("restored")
)


def copy_bounded(
    command: list[str],
    output: BinaryIO,
    *,
    limit: int,
    timeout: float,
    source: BinaryIO | None = None,
) -> int:
    deadline = time.monotonic() + timeout
    size = 0
    with (
        selectors.DefaultSelector() as selector,
        subprocess.Popen(
            command,
            stdin=source if source is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as process,
    ):
        try:
            assert process.stdout is not None
            selector.register(process.stdout, selectors.EVENT_READ)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    raise subprocess.TimeoutExpired(command, timeout)
                block = os.read(process.stdout.fileno(), min(65536, limit - size + 1))
                if not block:
                    break
                size += len(block)
                if size > limit:
                    raise RuntimeError("The restore probe exceeded its output size limit.")
                output.write(block)
            code = process.wait(timeout=max(0, deadline - time.monotonic()))
            if code:
                raise subprocess.CalledProcessError(code, command)
        finally:
            if process.poll() is None:
                process.kill()
    if not size:
        raise RuntimeError("The restore probe received no data.")
    return size


def fingerprint_output(command: list[str], *, source: BinaryIO | None = None) -> bytes:
    with BytesIO() as output:
        copy_bounded(command, output, limit=DIGEST_LIMIT, timeout=240 if source else 90, source=source)
        return output.getvalue()


def validate_result(label: str, baseline: bytes, restored: bytes, *, postgres: bool = False) -> int:
    if not baseline or restored != baseline:
        raise RuntimeError(f"{label} restore is empty or does not match the source.")
    rows = baseline.splitlines()
    if postgres:
        tables = tuple(COHORT_TABLES) if label == "behavioral_cohorts" else PG_TABLES
        if len(rows) != len(tables) or any(
            not re.fullmatch(rb"%s\|\d+\|[0-9a-f]{32}" % table.encode(), row)
            for table, row in zip(tables, rows, strict=True)
        ):
            raise RuntimeError("Missing PostgreSQL table verification.")
        return sum(int(row.split(b"|")[1]) for row in rows)
    if any(not re.fullmatch(rb"[0-9A-F]{64}", row) for row in rows):
        raise RuntimeError("Missing ClickHouse row digests.")
    return len(rows)


def run_offline(docker: list[str], image: str, postgres: bool) -> list[str]:
    if not re.fullmatch("sha256:[0-9a-f]{64}", image):
        raise ValueError("Use the image ID of the running lab service.")
    user = "postgres" if postgres else "clickhouse"
    data = "postgresql/data" if postgres else "clickhouse"
    return [
        *docker,
        "run",
        "--rm",
        "-i",
        "--pull",
        "never",
        "--network",
        "none",
        "--cpus",
        "2",
        "--memory=2g",
        "--memory-swap=2g",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,nosuid,nodev,noexec,size=1024m,mode=1777",
        "--tmpfs",
        f"/var/lib/{data}:rw,nosuid,nodev,noexec,size=32m,mode=1777",
        "--user",
        user,
        "--workdir",
        "/tmp",
        "--entrypoint",
        "/bin/bash" if postgres else "clickhouse",
        image,
    ]


DATABASES = {"posthog": PG_CHECK, "behavioral_cohorts": COHORT_CHECK}
CH_LABELS = {f"clickhouse-{node} {table}" for node in (2, 5) for table in REPLICA_TABLES}
COMPACT_LABELS = {f"clickhouse-1 {table}" for table in REPLICA_TABLES}
CH_COMMAND = [
    "local",
    "--path",
    "/tmp/data",
    "--max_threads",
    "2",
    "--max_memory_usage",
    "536870912",
    "--query",
    CH_RESTORE,
]


def _check_labels(archives: object) -> None:
    if not isinstance(archives, dict) or not any(
        set(archives) == tables | databases
        for tables in (CH_LABELS, COMPACT_LABELS)
        for databases in ({"posthog"}, DATABASES.keys())
    ):
        raise ValueError("The archive set is incomplete or has unexpected entries.")


def _archive_name(label: str) -> str:
    if label not in CH_LABELS | COMPACT_LABELS and label not in DATABASES:
        raise ValueError("Unknown backup label.")
    return label.replace(" ", "-") + ".dump"


def _write_file(path: Path, source: BinaryIO) -> str:
    with os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600), "w+b") as dest:
        source.seek(0)
        shutil.copyfileobj(source, dest, 1024**2)
        dest.flush()
        os.fsync(dest.fileno())
        dest.seek(0)
        return hashlib.file_digest(dest, "sha256").hexdigest()


class Snapshot:
    def __init__(self, directory: Path):
        self.directory = directory
        self.archives: dict[str, dict[str, str]] = {}
        self.started = datetime.now(UTC).isoformat()
        directory.mkdir(mode=0o700)

    def save(self, label: str, image: str, archive: BinaryIO, baseline: bytes) -> None:
        name = _archive_name(label)
        size = archive.seek(0, os.SEEK_END)
        if not 0 < size <= ARCHIVE_LIMIT or shutil.disk_usage(self.directory).free < size + 1024**3:
            raise ValueError("Check archive size and available space before saving this backup.")
        self.archives[label] = {
            "image": image,
            "sha256": _write_file(self.directory / name, archive),
            "fingerprint": hashlib.sha256(baseline).hexdigest(),
        }

    def finish(self) -> str:
        _check_labels(self.archives)
        manifest = {
            "version": 1,
            "started": self.started,
            "finished": datetime.now(UTC).isoformat(),
            "archives": self.archives,
        }
        raw = json.dumps(manifest, sort_keys=True, indent=2).encode()
        digest = _write_file(self.directory / "manifest.json", BytesIO(raw))
        fd = os.open(self.directory, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return digest


def _open_private(path: Path, limit: int) -> BinaryIO:
    source = os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb")
    info = os.fstat(source.fileno())
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
        or not 0 < info.st_size <= limit
    ):
        source.close()
        raise ValueError("Expected a private, nonempty archive or manifest owned by the current user.")
    return source


def replay_snapshot(directory: Path, digest: str, *, sudo: bool) -> None:
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("Select a private snapshot directory owned by the current user.")
    with _open_private(directory / "manifest.json", 16384) as source:
        raw = source.read()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("Check the snapshot manifest SHA-256.")
    manifest = json.loads(raw)
    if not isinstance(manifest, dict) or manifest.get("version") != 1:
        raise ValueError("Unknown manifest version.")
    archives = manifest.get("archives")
    _check_labels(archives)
    docker = ["sudo", "-n", "docker"] if sudo else ["docker"]
    with ExitStack() as files:
        verified = {}
        for label, entry in archives.items():
            if (
                not isinstance(entry, dict)
                or not all(isinstance(entry.get(k), str) for k in ("image", "sha256", "fingerprint"))
                or not re.fullmatch(r"[a-f0-9]{64}", entry["fingerprint"])
            ):
                raise ValueError("Invalid archive metadata.")
            command = run_offline(docker, entry["image"], label in DATABASES)
            command.extend(["-ec", PG_RESTORE, "restore", DATABASES[label]] if label in DATABASES else CH_COMMAND)
            try:
                archive = files.enter_context(_open_private(directory / _archive_name(label), ARCHIVE_LIMIT))
            except OSError as exc:
                raise ValueError("Unable to open a private archive.") from exc
            if hashlib.file_digest(archive, "sha256").hexdigest() != entry["sha256"]:
                raise ValueError("The archive checksum differs from the manifest.")
            archive.seek(0)
            verified[label] = (archive, command)
        for label, (archive, command) in verified.items():
            restored = fingerprint_output(command, source=archive)
            if hashlib.sha256(restored).hexdigest() != archives[label]["fingerprint"]:
                raise RuntimeError(f"{label} restored fingerprint differs from the source.")
            logger.info("Verified %s from the saved snapshot.", label)


class RestoreProbe:
    def __init__(self, lab: Lab, pg: PostgresProbe | None, snapshot: Snapshot | None = None):
        self.snapshot = snapshot
        self.lab = lab
        self.pg = pg
        self.docker = lab.docker[: lab.docker.index("compose")]

    def image_id(self, service: str) -> str:
        container = self.lab.compose("ps", "--quiet", service).strip()
        if not re.fullmatch("[0-9a-f]{64}", container):
            raise RuntimeError(f"Expected just one {service} container.")
        return subprocess.check_output(
            [*self.docker, "inspect", "--type", "container", "--format", "{{.Image}}", container], timeout=15, text=True
        ).strip()

    def restore(
        self,
        service: str,
        label: str,
        dump: list[str],
        fingerprint: list[str],
        restore: list[str],
        *,
        postgres: bool = False,
    ) -> None:
        command = [*self.lab.docker, "exec", "-T", service]
        image = self.image_id(service)
        offline = run_offline(self.docker, image, postgres)
        started = time.monotonic()
        baseline = fingerprint_output([*command, *fingerprint])
        with tempfile.TemporaryFile(dir="/dev/shm") as archive:
            size = copy_bounded([*command, *dump], archive, limit=ARCHIVE_LIMIT, timeout=180)
            if fingerprint_output([*command, *fingerprint]) != baseline:
                raise RuntimeError(f"{label} changed during the backup. Repeat with an idle lab.")
            archive.seek(0)
            recovery = time.monotonic()
            restored = fingerprint_output([*offline, *restore], source=archive)
            rows = validate_result(label, baseline, restored, postgres=postgres)
            if self.snapshot is not None:
                self.snapshot.save(label, image, archive, baseline)
        logger.info(
            "%s verified %d rows, %d bytes, backup %.1fs, restore %.1fs",
            label,
            rows,
            size,
            recovery - started,
            time.monotonic() - recovery,
        )

    def exercise(self) -> None:
        if self.pg is None or not self.lab.healthy() or not self.pg.healthy():
            raise RuntimeError("Wait for the lab to recover before testing restores.")
        self.lab.check_topology()
        leader = self.pg.primary()
        if not leader:
            raise RuntimeError("No PostgreSQL primary.")
        self.restore_sources(f"postgresql-{leader}", (2, 5))

    def restore_sources(self, primary: str, nodes: tuple[int, ...]) -> None:
        if shutil.disk_usage("/dev/shm").free < 1024**3:
            raise RuntimeError("The lab needs at least 1 GiB of free shared memory.")
        started = time.monotonic()
        databases = {"posthog": PG_CHECK}
        app = json.loads((self.lab.directory / "app.json").read_text())
        if "behavioral-cohorts-migrate" in app["services"]:
            databases["behavioral_cohorts"] = COHORT_CHECK
        for name, check in databases.items():
            database = ["-w", "-U", "postgres", "-p", "5433", "-d", name]
            self.restore(
                primary,
                name,
                ["pg_dump", "-Fc", "--no-owner", "--no-acl", "--lock-wait-timeout=5s", *database],
                ["psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", *database, "-c", check],
                ["-ec", PG_RESTORE, "restore", check],
                postgres=True,
            )
        for node in nodes:
            service = f"clickhouse-{node}"
            client = ["clickhouse-client", "--max_execution_time=75", "--query"]
            for table in REPLICA_TABLES:
                source = f"posthog.{table}"
                self.restore(
                    service,
                    f"{service} {table}",
                    [*client, f"SELECT * FROM {source} FORMAT Native"],
                    [*client, CH_CHECK.format(source)],
                    CH_COMMAND,
                )
        logger.info("Logical restore rehearsal took %.1fs", time.monotonic() - started)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--directory", type=Path)
    mode.add_argument("--replay-from", type=Path)
    parser.add_argument("--save-to", type=Path)
    parser.add_argument("--manifest-sha256")
    parser.add_argument("--project", default="posthog-cluster-lab")
    parser.add_argument("--sudo", action="store_true")
    parser.add_argument("--compact", action="store_true", help="Verify one shard in a numbered compact lab.")
    args = parser.parse_args()
    if args.replay_from is not None:
        if args.save_to or args.compact or not args.manifest_sha256:
            parser.error("Provide the separately recorded --manifest-sha256 for offline replay and omit --save-to.")
        replay_snapshot(args.replay_from, args.manifest_sha256, sudo=args.sudo)
        return
    if args.manifest_sha256:
        parser.error("Use --manifest-sha256 only for offline replay.")
    if args.compact:
        from tools.self_managed_deploy.compact_probe import CompactProbe

        app = CompactProbe(args.directory, args.project, args.sudo)
        if not app.healthy():
            raise RuntimeError("Wait for the compact lab to recover before testing restores.")
        snapshot = Snapshot(args.save_to) if args.save_to else None
        RestoreProbe(app.lab, None, snapshot).restore_sources("postgresql", (1,))
    else:
        lab = Lab(args.directory, args.project, args.sudo)
        hosts = require_lab(args.directory, args.project)
        snapshot = Snapshot(args.save_to) if args.save_to else None
        RestoreProbe(lab, PostgresProbe(lab, hosts), snapshot).exercise()
    if snapshot:
        logger.info("Snapshot manifest SHA-256 %s", snapshot.finish())


if __name__ == "__main__":
    main()

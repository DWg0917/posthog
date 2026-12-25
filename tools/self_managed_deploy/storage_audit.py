"""Check file references and the configured copy count without modifying volumes."""

import re
import subprocess
from dataclasses import dataclass

from tools.self_managed_deploy.cluster_health import ClusterChecks

BUCKETS = ("posthog", "posthog-files", "posthog-stage", "posthog-cohorts", "ai-blobs")


@dataclass(frozen=True)
class Volume:
    files: int
    deletes: int
    size: int
    modified: int
    compact_revision: int


@dataclass(frozen=True)
class Orphans:
    copies: int
    size: int


def _volumes(cluster: ClusterChecks, bucket: str) -> dict[int, dict[str, Volume]]:
    volumes: dict[int, dict[str, Volume]] = {}
    for host in cluster.hosts:
        for row in cluster.http(host, "8084/status")["Volumes"]:
            if row.get("Collection") != bucket:
                continue
            copies = volumes.setdefault(int(row["Id"]), {})
            if host in copies:
                raise ValueError("Duplicate volume record.")
            copies[host] = Volume(
                int(row["FileCount"]),
                int(row["DeleteCount"]),
                int(row["Size"]),
                int(row["ModifiedAtSecond"]),
                int(row["CompactRevision"]),
            )
    expected = 1 if len(cluster.hosts) == 1 and getattr(cluster, "storage_copies", 2) == 1 else 2
    if not volumes or any(len(copies) != expected for copies in volumes.values()):
        raise ValueError(
            "Expected exactly two copies per volume in the selected bucket."
            if expected == 2
            else "Expected one copy per compact volume."
        )
    return volumes


def _shell(cluster: ClusterChecks, command: str, *, locked: bool) -> str:
    host = cluster.hosts[0]
    script = f"lock\n{command}\nunlock\n" if locked else command + "\n"
    response = subprocess.run(
        [
            *cluster.compose,
            "exec",
            "-T",
            "seaweedfs" + cluster.suffix,
            "weed",
            "shell",
            "-master=" + host + ":9333",
            "-filer=" + host + ":8888",
        ],
        input=script,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=900,
        check=True,
    )
    return response.stdout.strip()


def _snapshot(output: str) -> list[str]:
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    if (
        len(lines) < 2
        or lines[0] != "collected filer entries from a consistent store snapshot"
        or not re.fullmatch(r"total \d+ directories, \d+ files", lines[1])
    ):
        raise ValueError("File metadata scan was incomplete.")
    return lines[2:]


def _orphan_report(output: str) -> dict[tuple[int, str], Orphans]:
    lines = _snapshot(output)
    if lines == ["no orphan data"]:
        return {}
    if lines and lines[-1] == "no orphan data":
        details = lines[:-1]
        if details and details[-1] == "This could be normal if multiple filers or no filers are used.":
            details = details[:-1]
        if len(details) != 1 or not re.fullmatch(r"Total\s+entries:\d+\s+orphan:0\s+0(?:\.0+)?%\s+0B", details[0]):
            raise ValueError("The empty orphan report conflicts with the scan details.")
        return {}
    orphans = {}
    for line in lines:
        match = re.fullmatch(
            r"dataNode:([\d.]+):8084\s+volume:(\d+)\s+entries:(\d+)\s+orphan:(\d+)\s+[\d.]+%\s+(\d+)B", line
        )
        if match:
            host, volume, entries, count, size = match.groups()
            pair = (int(volume), host)
            if pair in orphans or not 0 < int(count) <= int(entries):
                raise ValueError("Invalid orphan count.")
            orphans[pair] = Orphans(int(count), int(size))
        elif line == "This could be normal if multiple filers or no filers are used.":
            continue
        elif not line.startswith("Total"):
            raise ValueError("Unexpected storage scan output.")
    totals = re.findall(r"(?m)^Total\s+entries:\d+\s+orphan:(\d+)\s+[\d.]+%\s+(\d+)B\s*$", output)
    if totals != [(str(sum(row.copies for row in orphans.values())), str(sum(row.size for row in orphans.values())))]:
        raise ValueError("The orphan summary does not match the scanned replicas.")
    return orphans


def _differences(volumes: dict[int, dict[str, Volume]], orphans: dict[tuple[int, str], Orphans]) -> tuple[int, int]:
    remaining = set(orphans)
    mismatches = unexplained = 0
    for volume, copies in volumes.items():
        raw = set()
        adjusted = set()
        for host, row in copies.items():
            pair = (volume, host)
            remaining.discard(pair)
            missing = orphans.get(pair, Orphans(0, 0))
            if missing.copies > row.files or missing.size > row.size:
                raise ValueError("Orphan data exceeds the reported volume size.")
            raw.add((row.files, row.deletes, row.size))
            adjusted.add((row.files - missing.copies, row.deletes, row.size - missing.size))
        mismatches += int(len(raw) != 1)
        unexplained += int(len(adjusted) != 1)
    if remaining:
        raise ValueError("The orphan scan reported an unknown replica.")
    return mismatches, unexplained


def audit_storage(cluster: ClusterChecks, bucket: str) -> dict[str, int]:
    if bucket not in BUCKETS:
        raise ValueError("Choose a deployment bucket.")
    if not cluster.seaweedfs()["ok"]:
        raise ValueError("Check storage health before scanning files.")
    initial = _volumes(cluster, bucket)
    files = _shell(cluster, f"fs.verify -concurrency=2 /buckets/{bucket}", locked=False)
    match = re.fullmatch(
        r"total \d+ directories, (\d+) files\s+verified (\d+) files, error 0 files, pruned 0 entries", files
    )
    if not match or match[1] != match[2]:
        raise ValueError("Some files could not be verified.")
    references = _shell(
        cluster, f"volume.fsck -collection={bucket} -findMissingChunksInFiler -verifyNeedles", locked=True
    )
    if _snapshot(references):
        raise ValueError("Check the metadata scan for missing chunks or warnings.")
    orphans = _orphan_report(_shell(cluster, f"volume.fsck -collection={bucket} -cutoffTimeAgo=15m", locked=True))
    if initial != _volumes(cluster, bucket):
        raise ValueError("Volumes changed during the scan. Repeat on an idle bucket.")
    mismatches, unexplained = _differences(initial, orphans)
    return {
        "ok": int(not unexplained),
        "verified_files": int(match[2]),
        "volumes": len(initial),
        "replica_stat_mismatches": mismatches,
        "unexplained_mismatches": unexplained,
        "orphan_copies": sum(row.copies for row in orphans.values()),
        "orphan_bytes": sum(row.size for row in orphans.values()),
    }

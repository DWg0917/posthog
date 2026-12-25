import os
import sys
import json
import math
import time
import shutil
import argparse
import ipaddress
import subprocess
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from uuid import uuid4

from tools.self_managed_deploy.app_probe import PREFIXES, AppProbe
from tools.self_managed_deploy.cluster_health import CLICKHOUSE_GROUPS, GROUPS, arp_capacity, group_summary
from tools.self_managed_deploy.cluster_probe import wait_for
from tools.self_managed_deploy.compact_health import CompactChecks
from tools.self_managed_deploy.compact_probe import CompactProbe, replicated
from tools.self_managed_deploy.event_probe import CaptureWindow, capture_batch


def record(kind: str, **fields: object) -> None:
    sys.stdout.write(json.dumps(dict(at=datetime.now(UTC).isoformat(), kind=kind, **fields)) + "\n")
    sys.stdout.flush()


def resources() -> dict[str, float]:
    mem = int(
        next(
            line.split()[1]
            for line in Path("/proc/meminfo").read_text().splitlines()
            if line.startswith("MemAvailable:")
        )
    )
    return {
        "disk_gib": round(shutil.disk_usage("/").free / 2**30, 2),
        "memory_gib": round(mem / 2**20, 2),
        "load": os.getloadavg()[0],
    }


def guard(stats: dict[str, float]) -> None:
    if stats["disk_gib"] < 35 or stats["memory_gib"] < 6:
        raise RuntimeError("resource reserve")


def sample(app: AppProbe, baseline: dict[str, tuple[str, int]] | None = None) -> dict[str, tuple[str, int]]:
    stats = resources()
    guard(stats)
    compact = isinstance(app, CompactProbe)
    clickhouse_groups = CompactChecks.clickhouse_groups if compact else CLICKHOUSE_GROUPS
    groups = (CompactChecks.app_groups if compact else GROUPS) + clickhouse_groups
    state = group_summary(app.lab.kafka("group", "describe", "--print-summary", *groups))
    clickhouse_members = len(app.lab.replicas) if compact else 3
    lag = {
        name: state[name][2]
        for name in groups
        if name in state
        and state[name][0] == "Stable"
        and state[name][1] >= (clickhouse_members if name in clickhouse_groups else 2)
    }
    bad = []
    restarts = 0
    containers: dict[str, tuple[str, int]] = {}
    for project in (app.project, app.lab.docker[app.lab.docker.index("-p") + 1]):
        ids = subprocess.check_output(
            [*app.docker, "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}"], text=True, timeout=15
        ).split()
        if not ids:
            raise RuntimeError("missing project")
        lines = subprocess.check_output(
            [
                *app.docker,
                "inspect",
                "--format",
                "{{.ID}} {{.Name}} {{.State.Status}} {{.RestartCount}} {{.State.OOMKilled}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}",
                *ids,
            ],
            text=True,
            timeout=20,
        )
        rows = lines.splitlines()
        if len(rows) != len(ids):
            raise RuntimeError("incomplete container inspection")
        for line in rows:
            container_id, name, status, restart, oom, health = line.split()
            if name in containers:
                raise RuntimeError("duplicate container inspection")
            containers[name] = (container_id, int(restart))
            restarts += int(restart)
            if status != "running" or oom == "true" or health not in {"none", "healthy"}:
                bad.append(name)
    changed = (
        []
        if baseline is None
        else sorted(name for name in containers.keys() | baseline.keys() if containers.get(name) != baseline.get(name))
    )
    neighbors = arp_capacity()
    record(
        "sample",
        **stats,
        lag=lag,
        containers=len(containers),
        restarts=restarts,
        bad=bad,
        changed=changed,
        neighbors=neighbors,
    )
    if neighbors and not neighbors["ok"]:
        raise RuntimeError("IPv4 neighbor table is full")
    if changed:
        raise RuntimeError("container membership, identity or restart count changed")
    if bad or len(lag) != len(groups) or max(lag.values()) > 50000:
        raise RuntimeError("consumer or container health")
    return containers


def exercise(
    app: AppProbe, token: str, rate: int, seconds: int, number: int, *, started: Event | None = None
) -> list[str]:
    window = CaptureWindow(app.guest, app.team, token)
    batch_size = min(rate, 50)
    latencies = []
    routes: list[str] = []
    start = time.monotonic()
    record("begin", number=number, marker=str(window.marker), rate=rate, seconds=seconds)
    for offset in range(0, rate * seconds, batch_size):
        time.sleep(max(0, start + offset / rate - time.monotonic()))
        if offset % rate == 0:
            guard(resources())
        now = datetime.now(UTC).isoformat(timespec="milliseconds")
        events = []
        for i in range(offset, min(offset + batch_size, rate * seconds)):
            uid = str(uuid4())
            person = f"load-{i % 1024}"
            window.expected[uid] = person
            events.append(
                {
                    "uuid": uid,
                    "event": f"pilot_handoff_{window.marker}",
                    "timestamp": now,
                    "distinct_id": person,
                    "properties": {"Region": "lab", "sequence": i},
                    "options": {"process_person_profile": False},
                }
            )
        tick = time.monotonic()
        route = capture_batch(app.guest, token, events)
        latencies.append((time.monotonic() - tick) * 1000)
        routes.append(route or "unknown")
        if started and offset == rate * 2:
            started.set()
    elapsed = time.monotonic() - start
    sent = time.monotonic()
    if isinstance(app, CompactProbe):
        window.verify(app.lab)
        wait_for("Matched the load on every ClickHouse replica.", lambda: replicated(app.lab, window))
    else:
        window.verify(app.lab, replicas=True)
    latencies.sort()
    record(
        "verified",
        number=number,
        events=len(window.expected),
        rate=rate,
        eps=round(len(window.expected) / max(seconds, elapsed), 2),
        p95_ms=round(latencies[math.ceil(len(latencies) * 0.95) - 1], 2),
        p99_ms=round(latencies[math.ceil(len(latencies) * 0.99) - 1], 2),
        max_ms=round(max(latencies), 2),
        verify_s=round(time.monotonic() - sent, 2),
        routes=Counter(routes),
        **resources(),
    )
    return routes


def capture_under_load(app: CompactProbe, token: str, host: str) -> None:
    if not isinstance(app, CompactProbe) or host not in PREFIXES:
        raise ValueError("Choose one application in a disposable compact lab.")
    primary = PREFIXES[host] + "capture"
    survivor = next(prefix + "capture:3000" for name, prefix in PREFIXES.items() if name != host)
    started = Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(exercise, app, token, 1000, 20, 0, started=started)
        if not started.wait(10) or future.done():
            future.result()
            raise RuntimeError("Load did not stabilize before the outage.")
        try:
            app.compose("stop", "-t", "0", primary, timeout=30)
            if app.compose("ps", "--all", "--format", "{{.ExitCode}}", primary).strip() != "137":
                raise RuntimeError("The capture process did not exit forcibly.")
            routes = future.result()
            if (
                len(routes) != 400
                or set(routes[:40]) != {primary + ":3000", survivor}
                or primary + "-standby:3000" not in routes
                or set(routes[-40:]) != {survivor}
            ):
                raise RuntimeError("Check primary, standby and survivor routing under load.")
            record(
                "failover",
                host=host,
                final_survivor_batches=40,
                standby_batches=routes.count(primary + "-standby:3000"),
            )
        finally:
            app.compose(
                "up",
                "--wait",
                "--wait-timeout",
                "120",
                "--no-deps",
                "--no-recreate",
                "--no-build",
                "--pull",
                "never",
                "-d",
                primary,
                timeout=150,
            )
            wait_for("Both capture origins rejoined after load.", app.check_origins, 60)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--project", required=True)
    topology = parser.add_mutually_exclusive_group(required=True)
    topology.add_argument("--lab-address", type=ipaddress.IPv4Address)
    topology.add_argument("--compact", action="store_true")
    parser.add_argument("--seconds-per-rate", type=int, choices=range(5, 31), default=30)
    parser.add_argument("--sudo", action="store_true")
    parser.add_argument("--exercise-failover", action="store_true")
    duration = parser.add_mutually_exclusive_group()
    duration.add_argument("--capture-failover", choices=tuple(PREFIXES))
    duration.add_argument("--hours", type=int, choices=range(1, 73))
    duration.add_argument("--minutes", type=int, choices=range(1, 60))
    args = parser.parse_args()
    if bool(args.capture_failover) != args.exercise_failover or (args.capture_failover and not args.compact):
        parser.error("Use --capture-failover with --compact and --exercise-failover together.")
    if args.compact:
        app = CompactProbe(args.directory, args.project, args.sudo)
        ready = app.healthy()
    else:
        app = AppProbe(args.directory.resolve(), args.project, args.lab_address, args.sudo)
        ready = app.lab.healthy()
    if not ready or not app.login_pages():
        raise RuntimeError("unhealthy lab")
    app.team, token = app.pilot.login(False)
    before = arp_capacity()
    baseline = sample(app)
    start = time.monotonic()
    minutes = args.minutes or (args.hours or 0) * 60
    if args.capture_failover:
        if not isinstance(app, CompactProbe):
            raise ValueError("Use an isolated compact lab for the capture outage.")
        capture_under_load(app, token, args.capture_failover)
        sample(app, baseline)
    elif not minutes:
        for i, rate in enumerate((100, 300, 600, 1000)):
            exercise(app, token, rate, args.seconds_per_rate, i)
            sample(app, baseline)
    else:
        end = start + minutes * 60
        i = 0
        while time.monotonic() < end:
            if i % 10 == 0 and not app.session({"app-1", "app-2"}):
                raise RuntimeError("session continuity")
            exercise(app, token, 6, 45, i)
            sample(app, baseline)
            i += 1
            time.sleep(max(0, min(end, start + 60 * i) - time.monotonic()))
        sample(app, baseline)
    if not app.session({"app-1", "app-2"}):
        raise RuntimeError("session continuity")
    if isinstance(app, CompactProbe):
        wait_for("All data roles recovered after load.", app.healthy, 180)
    after = arp_capacity()
    if before and (not after or not after["ok"] or after["overflows_total"] != before["overflows_total"]):
        raise RuntimeError("Check IPv4 neighbor capacity during load.")
    record("complete", elapsed_s=round(time.monotonic() - start, 1))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        record("failed", error=type(exc).__name__)
        raise

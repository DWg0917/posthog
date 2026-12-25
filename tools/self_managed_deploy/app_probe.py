"""Test cross-host reads and a whole application stack outage in a dual-app lab."""

import json
import time
import logging
import argparse
import ipaddress
import subprocess
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from tools.self_managed_deploy.analytics_probe import check_analytics
from tools.self_managed_deploy.browserless_lab import prepare_browsers
from tools.self_managed_deploy.chat_fixture import FIRST_ANSWER, FIRST_PROMPT, MODEL, SECOND_ANSWER, SECOND_PROMPT
from tools.self_managed_deploy.chat_probe import check_analysis, checked_turn
from tools.self_managed_deploy.cluster_health import GROUPS, group_summary
from tools.self_managed_deploy.cluster_probe import Lab, wait_for
from tools.self_managed_deploy.cohort_probe import check_realtime_cohorts
from tools.self_managed_deploy.definition_probe import check_definitions
from tools.self_managed_deploy.event_probe import CaptureWindow
from tools.self_managed_deploy.export_probe import start_export, verify_download
from tools.self_managed_deploy.ingress import ORIGIN_HEALTH_PATH
from tools.self_managed_deploy.live_probe import verify_livestream
from tools.self_managed_deploy.operations import _verify_app_runtime
from tools.self_managed_deploy.reader import Reader, expected_reader_hosts
from tools.self_managed_deploy.replay_probe import verify_video_exports
from tools.self_managed_deploy.replay_renderer import RENDERER
from tools.self_managed_deploy.report_probe import verify_reports
from tools.self_managed_deploy.state_probe import CACHES, CacheProbe, require_lab
from tools.self_managed_deploy.subscription_probe import check_subscription, lab_login
from tools.self_managed_deploy.workflow_probe import check_workflows
from tools.self_managed_deploy.workflows import MATCHER, MATCHER_GROUPS

logger = logging.getLogger(__name__)
ORIGINS = {"app-1": "app-origin:80", "app-2": "second-origin:80"}
PREFIXES = {"app-1": "", "app-2": "second-"}


def monitor_session(
    app: "AppProbe", label: str, operation: Callable[[], object], *, require_both: bool = False
) -> bool:
    seen: set[str] = set()
    failures = calls = 0
    longest = 0.0
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(operation)
        while not task.done() or calls == 0:
            started = time.monotonic()
            try:
                response = app.pilot.request("/api/users/@me/")
                origin = response.headers.get("X-Lab-Upstream", "")
                if response.json()["team"]["id"] != app.team or origin not in ORIGINS.values():
                    raise RuntimeError("The session changed projects or reached an unknown origin.")
                seen.add(origin)
            except Exception as error:
                failures += 1
                reason = (
                    str(error)[:8]
                    if isinstance(error, RuntimeError) and str(error).startswith("HTTP ")
                    else type(error).__name__
                )
                logger.warning("Session request failed during %s (%s).", label, reason)
            calls += 1
            longest = max(longest, time.monotonic() - started)
            time.sleep(0.5)
        task.result()
    logger.info(
        "%s. Successful session reads %d/%d, slowest %.2fs, origins %d.",
        label,
        calls - failures,
        calls,
        longest,
        len(seen),
    )
    return failures == 0 and (not require_both or seen == set(ORIGINS.values()))


def host_services(config: dict) -> set[str]:
    if set(config["networks"]) - {"default"} != {
        name for name, network in config["networks"].items() if network.get("internal") is True
    }:
        raise ValueError("Expected only internal app networks in the dual lab.")
    active = {name for name, service in config["services"].items() if not service.get("profiles")}
    first = {name for name in active if name != "lab-lb" and not name.startswith("second-")}
    required = {"web", "proxy", "personhog-replica", "personhog-router-leader", "personhog-leader", "personhog-writer"}
    if not required <= first or active != (first | {"second-" + name for name in first} | {"lab-lb"}):
        raise ValueError("Expected two matching stacks and a separate lab load balancer.")
    if "lab-chat" in first:
        for prefix in PREFIXES.values():
            web = config["services"][prefix + "web"]["environment"]
            name = prefix + "lab-chat"
            gateway = config["services"][name]["environment"]
            if (
                web.get("AI_GATEWAY_URL") != f"http://{name}:8080/v1"
                or web.get("SELF_MANAGED_AI_MODEL") != MODEL
                or web.get("SELF_MANAGED_AI_PROVIDER") != "fixture"
                or not gateway.get("LAB_CHAT_TOKEN")
                or gateway["LAB_CHAT_TOKEN"] != web.get("AI_GATEWAY_API_KEY")
            ):
                raise ValueError("Chat probes require a local lab fixture on each app host.")
    return first


def reader_routers(app: dict, data: dict) -> dict[str, str]:
    services = app["services"]
    readers = [
        reader for name, reader in (("snuffle", Reader.SNUFFLE), ("cohort-seeder", Reader.COHORTS)) if name in services
    ]
    if not readers:
        return {}
    routers = {}
    for prefix in PREFIXES.values():
        name = prefix + "app-clickhouse-router"
        network = services.get(name, {}).get("networks", {}).get("default")
        if not network or not network.get("ipv4_address"):
            raise ValueError(f"Configure a fixed address for {name} before running a reader probe.")
        routers[name] = network["ipv4_address"]
    for index in range(1, 7):
        node = data["services"][f"clickhouse-{index}"]
        for reader in readers:
            if expected_reader_hosts(node, data["configs"], reader) != set(routers.values()):
                raise ValueError(f"ClickHouse node {index} allows different addresses for {reader.value}.")
    return routers


class AppProbe:
    app_groups = GROUPS

    def __init__(self, directory: Path, project: str, address: ipaddress.IPv4Address, sudo: bool):
        from tools.self_managed_deploy.pilot_smoke import Pilot

        self.lab = Lab(directory, project, sudo)
        self.sudo = sudo
        self.hosts = require_lab(directory, project)
        path = directory / "app.json"
        app = json.loads(path.read_text())
        self.project = app["name"]
        self.first = host_services(app)
        self.network = app["networks"]["default"]["name"]
        self.routers = reader_routers(app, json.loads((directory / "compose.json").read_text()))
        self.docker = ["sudo", "-n", "docker"] if sudo else ["docker"]
        self.app = [
            *self.docker,
            "compose",
            "--progress",
            "quiet",
            "--parallel",
            "10",
            "-p",
            self.project,
            "-f",
            str(path),
        ]
        self.pilot = Pilot(directory, address)
        self.guest = Pilot(directory, address)
        self.marker = uuid4()
        self.team = 0

    def compose(self, *args: str, data: str | None = None, timeout: int = 90) -> str:
        return subprocess.run(
            [*self.app, *args], input=data, text=True, stdout=subprocess.PIPE, check=True, timeout=timeout
        ).stdout

    def check_router_addresses(self) -> None:
        for name, address in self.routers.items():
            container = self.compose("ps", "-q", name).strip()
            if not container:
                raise RuntimeError(f"Start {name} before running the reader probe.")
            output = subprocess.check_output(
                [
                    *self.docker,
                    "inspect",
                    "--type",
                    "container",
                    "--format",
                    "{{json .NetworkSettings.Networks}}",
                    container,
                ],
                text=True,
                timeout=15,
            )
            links = json.loads(output)
            link = links.get(self.network, {})
            if (
                set(links) != {self.network}
                or link.get("IPAddress") != address
                or (link.get("IPAMConfig") or {}).get("IPv4Address") != address
            ):
                raise RuntimeError(f"Recreate {name} with its configured static address before testing failover.")

    def assignment(self) -> str | None:
        state = self.lab.compose(
            "exec",
            "-T",
            "etcd-1",
            "etcdctl",
            "--endpoints=http://127.0.0.1:2379",
            "get",
            "/personhog/assignments/0",
            "--print-value-only",
        )
        if not state.strip():
            return None
        row = json.loads(state)
        if row.get("status") != "Active":
            return None
        name = row["owner"].removeprefix("personhog-leader-")
        if name not in PREFIXES or row.get("partition") != 0:
            raise RuntimeError("Unexpected PersonHog assignment.")
        return name

    def groups(self, size: int) -> bool:
        expected = self.app_groups + MATCHER_GROUPS if MATCHER in self.first else self.app_groups
        output = self.lab.kafka("group", "describe", *expected)
        summary = group_summary(output)
        if set(summary) != set(expected) or any(
            state != "Stable" or members != size for state, members, _ in summary.values()
        ):
            return False
        for name, (_, members, lag) in summary.items():
            logger.info("%s has %d members and lag %d", name, members, lag)
        for line in output.splitlines():
            if line.startswith(
                (
                    "cohort_membership_changed ",
                    "personhog_updates ",
                    "session_recording_snapshot_item_events ",
                    "logs_ingestion ",
                    "ingestion-traces ",
                    "metrics_ingestion ",
                )
            ):
                logger.info("Topic, partition, offset, start, end and lag: %s", " ".join(line.split()[:6]))
        return True

    def login_pages(self) -> bool:
        seen = set()
        for _ in range(6):
            response = self.guest.request("/login")
            if b"<html" not in response.content or b"</html>" not in response.content:
                raise RuntimeError("The login page was incomplete.")
            seen.add(response.headers.get("X-Lab-Upstream"))
            if seen == set(ORIGINS.values()):
                return True
        return False

    def session(self, expected: set[str]) -> bool:
        seen = set()
        for _ in range(6):
            response = self.pilot.request("/api/users/@me/")
            if response.json()["team"]["id"] != self.team:
                raise RuntimeError("The original session changed projects.")
            seen.add(response.headers.get("X-Lab-Upstream"))
        return seen == {ORIGINS[host] for host in expected}

    def person(self, host: str, value: UUID, *, write: bool) -> dict | None:
        script = Path(__file__).with_name("person_probe.py").read_text()
        return json.loads(
            self.compose(
                "exec",
                "-T",
                PREFIXES[host] + "web",
                "python",
                "-Bu",
                "-",
                str(self.team),
                str(self.marker),
                str(value),
                "write" if write else "read",
                data=script,
                timeout=50,
            )
        )

    def persisted(self, value: UUID, expected: dict) -> bool:
        for node in self.hosts:
            result = self.lab.compose(
                "exec",
                "-T",
                f"postgresql-{node}",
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
                "posthog",
                "-v",
                f"team={self.team}",
                "-v",
                f"person={expected['person']}",
                "-v",
                f"version={expected['version']}",
                "-v",
                f"marker={value}",
                data="SELECT 1 FROM posthog_person WHERE team_id=:'team' AND id=:'person' AND version=:'version' AND properties->>'private_probe'=:'marker';",
            )
            if result.strip() != "1":
                return False
        return True

    def write_and_check(self, writer: str, previous: dict | None = None) -> tuple[UUID, dict]:
        value = uuid4()
        result = None

        def write_once() -> bool:
            nonlocal result
            result = self.person(writer, value, write=True)
            return result is not None

        wait_for(f"Updated the synthetic person through {writer}.", write_once)
        if not result or (
            previous and (previous["person"] != result["person"] or previous["version"] >= result["version"])
        ):
            raise RuntimeError("The original synthetic person did not advance.")
        expected = result
        wait_for(
            f"PostgreSQL confirmed version {expected['version']} on every configured host.",
            lambda: self.persisted(value, expected),
        )
        return value, expected

    def check_both(self, value: UUID, expected: dict) -> None:
        for host in PREFIXES:
            if self.person(host, value, write=False) != expected:
                raise RuntimeError(f"The strong read through {host} returned a different version.")
        logger.info("Both PersonHog routers returned version %d.", expected["version"])

    def temporal(self, failover: bool) -> None:
        script = Path(__file__).with_name("temporal_probe.py").read_text()
        marker = uuid4().hex

        def run(phase: str, service: str = "web") -> None:
            result = self.compose("exec", "-T", service, "python", "-Bu", "-", phase, marker, data=script, timeout=115)
            logger.info("%s", result.strip())

        def healthy() -> bool:
            services = {f"temporal-{n}" for n in self.hosts}
            status = self.lab.compose(
                "ps", "--all", "--format", "{{.Service}} {{.State}} {{.Health}}", *sorted(services)
            )
            return set(status.splitlines()) == {f"{name} running healthy" for name in services}

        wait_for("All Temporal nodes are healthy.", healthy, 120)
        run("workers")
        run("start")
        started = time.monotonic()
        try:
            if failover:
                self.lab.compose("stop", "-t", "25", "temporal-1")
                if self.lab.compose("ps", "-q", "--status", "running", "temporal-1").strip():
                    raise RuntimeError("The first Temporal server is still running.")
            run("resume", "second-web")
            logger.info("Confirmed Temporal workflow transfer in %.1fs.", time.monotonic() - started)
        finally:
            if failover:
                self.lab.compose("start", "temporal-1")
                wait_for("All Temporal nodes recovered.", healthy, 180)
        run("check")
        run("rejoined")

    def capture_failover(self, host: str, token: str) -> None:
        if host not in PREFIXES or not {"capture", "capture-standby"} <= self.first:
            raise ValueError("Use a dual lab with a primary and standby capture process per app host.")
        capture = CaptureWindow(self.guest, self.team, token, interval=0.1)
        primary = PREFIXES[host] + "capture"
        standby = primary + "-standby:3000"
        survivor = next(name for name in PREFIXES if name != host)
        config = self.compose("exec", "-T", "lab-lb", "cat", "/etc/caddy/Caddyfile")
        if f"health_uri {ORIGIN_HEALTH_PATH}" not in {line.strip() for line in config.splitlines()}:
            raise ValueError("Configure the lab load balancer to check origin readiness before stopping capture.")
        running = set(self.compose("ps", "--services", "--status", "running").splitlines())
        if not all(prefix + role in running for prefix in PREFIXES.values() for role in ("capture", "capture-standby")):
            raise RuntimeError("All four capture processes must be running before the drill.")
        seen = set()
        for _ in range(6):
            response = self.guest.request(ORIGIN_HEALTH_PATH, timeout=5)
            if response.json().get("capture") is not True:
                raise RuntimeError("Each origin must check its own capture process.")
            seen.add(response.headers.get("X-Lab-Upstream"))
        if seen != set(ORIGINS.values()) or not self.session(set(ORIGINS)):
            raise RuntimeError("Both app origins must be ready and accept the original login.")

        if {capture.send() for _ in range(4)} != {prefix + "capture:3000" for prefix in PREFIXES.values()}:
            raise RuntimeError("Confirm both primary capture processes serve requests before the drill.")
        stopped = False

        def stop_and_wait() -> None:
            nonlocal stopped
            stopped = True
            if not monitor_session(
                self, f"{primary} shutdown", lambda: self.compose("stop", "-t", "65", primary, timeout=95)
            ):
                raise RuntimeError("Session reads failed during capture shutdown.")
            if self.compose("ps", "-q", "--status", "running", primary).strip():
                raise RuntimeError("The selected capture process is still running.")
            wait_for("Only the surviving app serves the session.", lambda: self.session({survivor}), 45)

        try:
            capture.during(stop_and_wait)
            if not capture.upstreams[standby]:
                raise RuntimeError("No event batch reached the standby before the load balancer removed the origin.")
            if capture.send() != PREFIXES[survivor] + "capture:3000":
                raise RuntimeError("Capture did not move to the surviving app.")
            capture.verify(self.lab)
        finally:
            if stopped:
                self.compose("start", primary)
                wait_for("Both app origins rejoined after capture recovery.", lambda: self.session(set(ORIGINS)), 120)
        wait_for("The recovered primary accepted a new batch.", lambda: capture.send() == primary + ":3000", 45)
        capture.verify(self.lab, replicas=True)
        logger.info(
            "Confirmed capture request routing across the outage. Batches by process %s.", dict(capture.upstreams)
        )

    def cache_failover(self, role: str) -> None:
        if not self.session(set(ORIGINS)):
            raise RuntimeError("Both app origins must accept the original login before a cache outage.")
        cache = CacheProbe(self.lab, self.hosts, role)
        continuous = monitor_session(self, f"{role} failover", lambda: cache.exercise(True), require_both=True)
        if not self.session(set(ORIGINS)) or not continuous:
            raise RuntimeError("The login did not work continuously on both app origins.")
        self.local_services()

    def exercise_chat_turn(self, *, follow_up: bool) -> None:
        if "lab-chat" not in self.first:
            return
        base = f"/api/projects/{self.team}/conversations/"
        path = f"{base}{self.marker}/"
        prompt = SECOND_PROMPT if follow_up else FIRST_PROMPT
        reply = SECOND_ANSWER if follow_up else FIRST_ANSWER
        if checked_turn(self.pilot, base, self.marker, prompt) != reply:
            raise RuntimeError("The chat stream did not end with the expected model response.")
        detail = self.pilot.request(path).json()
        expected = [FIRST_PROMPT, FIRST_ANSWER]
        if follow_up:
            expected.extend([SECOND_PROMPT, SECOND_ANSWER])
        if detail["status"] != "idle" or [item["content"] for item in detail["messages"]] != expected:
            raise RuntimeError("Chat history did not preserve the expected message sequence.")
        logger.info("Verified %d chat messages with idempotent retry and reconnect.", len(expected))
        if follow_up:
            self.pilot.request(path, method="DELETE")

    def local_services(self) -> None:
        org = self.pilot.request("/api/organizations/@current/").json()
        billing = f"/api/organizations/{org['id']}/billing/"
        overview = self.pilot.request(billing).json()
        products = overview["products"]
        expected = sorted(feature["key"] for feature in org["available_product_features"])
        actual = sorted(feature["key"] for product in products for feature in product["features"])
        if (
            not expected
            or actual != expected
            or overview["has_active_subscription"] is not False
            or any(
                product["no_billing_limit"] is not True or product["usage_limit"] is not None for product in products
            )
        ):
            raise RuntimeError("The billing catalog differs from the uncapped organization features.")
        projects = self.pilot.request(f"{billing}projects/").json()["results"]
        if not any(project["id"] == self.team and not project["deleted"] for project in projects):
            raise RuntimeError("The current project is absent from the billing project list.")
        month = datetime.now(UTC).strftime("%Y-%m")
        statement = self.pilot.request(f"{billing}statement/", params={"month": month}).json()
        counts = statement["events_by_team"]
        if (
            statement["organization_id"] != org["id"]
            or str(self.team) not in counts
            or any(type(count) is not int or count < 0 for count in counts.values())
            or sum(counts.values()) != statement["events"]
            or statement["currency"] != "CNY"
            or (statement["events"] * statement["price_fen_per_million"] + 500_000) // 1_000_000
            != statement["amount_fen"]
        ):
            raise RuntimeError("The local usage estimate does not match this organization and project.")
        history = self.pilot.request(f"/api/projects/{self.team}/conversations/", params={"limit": 1}).json()
        if not isinstance(history.get("results"), list) or any("messages" in item for item in history["results"]):
            raise RuntimeError("Expected conversation summaries without message bodies.")
        logger.info("Verified %d local features, the monthly usage estimate and private chat history.", len(actual))

    def exercise(
        self,
        failover: bool,
        *,
        livestream: bool = False,
        cache: str | None = None,
        capture_host: str | None = None,
        file_export: bool = False,
        video_export: bool = False,
        report_export: bool = False,
        subscription: bool = False,
        analytics: bool = False,
        definitions: bool = False,
        certutil: str = "certutil",
        workflows: bool = False,
        realtime_cohorts: bool = False,
        cohort_failover: bool = False,
    ) -> None:
        if subscription and not {"lab-chat", "lab-mail", "lab-smtp"} <= self.first:
            raise ValueError("Enable the subscription and chat fixtures on both lab hosts.")
        if file_export:
            self.lab.require_stage_routers()
        if video_export and RENDERER not in self.first:
            raise ValueError("Enable the replay renderer on both lab hosts before testing video exports.")
        if not self.lab.healthy():
            raise RuntimeError("Check Kafka and ClickHouse health before testing failover.")
        self.check_router_addresses()
        if report_export:
            prepare_browsers(self, certutil)
        wait_for("Both app origins served the login page.", self.login_pages)
        self.team, token = lab_login(self, create=False) if subscription else self.pilot.login(False)
        self.local_services()
        wait_for("Both app origins accepted the same login.", lambda: self.session(set(PREFIXES)))
        wait_for("Both sets of consumers are stable.", lambda: self.groups(2))
        if realtime_cohorts or cohort_failover:
            if not {"cohort-stream-processor", "cohort-seeder", "cohort-event-shuffler"} <= self.first:
                raise ValueError("Run the cohort check on a dual lab configured for real-time cohort serving.")
            check_realtime_cohorts(
                self.pilot, self.lab, self.team, token, failover_compose=self.compose if cohort_failover else None
            )
        if workflows:
            if MATCHER not in self.first:
                raise RuntimeError("Workflow checks require the subscription matcher on each app host.")
            check_workflows(self.pilot, self.lab, self.team, token)
        if capture_host:
            self.capture_failover(capture_host, token)
        if cache:
            self.cache_failover(cache)
        if livestream:
            verify_livestream(self.pilot, self.team, token, set(ORIGINS.values()))
        owner = self.assignment()
        if owner is None:
            raise RuntimeError("Expected an active PersonHog assignment.")
        survivor = next(name for name in PREFIXES if name != owner)
        self.pilot.capture(token, str(self.marker))
        value, expected = self.write_and_check(survivor)
        self.check_both(value, expected)
        if "lab-chat" in self.first:
            check_analysis(self.pilot, self.lab, self.team, token)
        self.exercise_chat_turn(follow_up=False)
        export = start_export(self.pilot, self.lab, self.team, token) if file_export else None
        recording = self.pilot.check_replay(self.team, token, uuid4().hex) if video_export else None
        if not failover:
            self.exercise_chat_turn(follow_up=True)
            if export:
                verify_download(self.pilot, export)
            if recording:
                verify_video_exports(self.pilot, self.team, recording, sudo=self.sudo)
            if report_export:
                verify_reports(self.pilot, self.team, sudo=self.sudo)
            if analytics:
                check_analytics(self.pilot, self.team, token)
            if definitions:
                check_definitions(self.pilot, self.lab, self.team, token)
            if subscription:
                check_subscription(self, token, tuple(PREFIXES.values()))
            return
        services = sorted(PREFIXES[owner] + name for name in self.first)
        active = set(self.compose("ps", "--services", "--status", "running").splitlines())
        required = self.first | {"second-" + name for name in self.first} | {"lab-lb"}
        if active != required or self.assignment() != owner:
            raise RuntimeError("The app lab is changing. Check all services and assignments.")
        logger.info("Stopping %d services on %s, including the active PersonHog leader.", len(services), owner)
        start = time.monotonic()
        try:
            stopped_cleanly = monitor_session(
                self, f"{owner} shutdown", lambda: self.compose("stop", *services, timeout=330)
            )
            wait_for("The surviving router has an active leader.", lambda: self.assignment() == survivor)
            if not self.session({survivor}):
                raise RuntimeError("The original login did not survive the app outage.")
            logger.info("Confirmed handover %.1f seconds after starting shutdown.", time.monotonic() - start)
            wait_for("The surviving consumer groups are stable.", lambda: self.groups(1))
            if livestream:
                verify_livestream(self.pilot, self.team, token, {ORIGINS[survivor]})
            value, expected = self.write_and_check(survivor, expected)
            self.exercise_chat_turn(follow_up=True)
            self.pilot.check_project(self.team, token, replay=True, flags=True)
            if export:
                verify_download(self.pilot, export)
            if recording:
                verify_video_exports(self.pilot, self.team, recording, sudo=self.sudo)
            if report_export:
                verify_reports(self.pilot, self.team, sudo=self.sudo)
            if analytics:
                check_analytics(self.pilot, self.team, token)
            if definitions:
                check_definitions(self.pilot, self.lab, self.team, token)
            if subscription:
                check_subscription(self, token, (PREFIXES[survivor],))
            self.local_services()
        finally:
            logger.info("Restoring all services on %s.", owner)

            def restore() -> None:
                router = PREFIXES[owner] + "app-clickhouse-router"
                try:
                    if router in services:
                        self.compose("start", router)
                finally:
                    self.compose(
                        "up",
                        "-d",
                        "--no-recreate",
                        "--no-build",
                        "--no-deps",
                        "--pull",
                        "never",
                        "--wait",
                        "--wait-timeout",
                        "300",
                        *services,
                        timeout=360,
                    )

            resumed_cleanly = monitor_session(self, f"{owner} recovery", restore)
            self.check_router_addresses()
            wait_for("Both app origins served the login page after recovery.", self.login_pages)
            wait_for("Both app origins accepted the initial login again.", lambda: self.session(set(PREFIXES)))
            wait_for("Both sets of consumers rejoined.", lambda: self.groups(2))
            if _verify_app_runtime(self.app, required):
                raise RuntimeError("The original app services did not recover cleanly.")
        if not stopped_cleanly or not resumed_cleanly:
            raise RuntimeError("Session reads failed during application shutdown or recovery.")
        self.check_both(value, expected)
        if livestream:
            verify_livestream(self.pilot, self.team, token, set(ORIGINS.values()))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--project", default="posthog-cluster-lab")
    parser.add_argument("--lab-address", required=True, type=ipaddress.IPv4Address)
    parser.add_argument("--sudo", action="store_true")
    parser.add_argument(
        "--cohort-failover",
        action="store_true",
        help="Run the real-time cohort test, abruptly stop the active processor, verify S3 recovery, and restart it.",
    )
    parser.add_argument(
        "--realtime-cohorts",
        action="store_true",
        help="Build a real-time cohort from past events and person properties, then verify flag evaluation.",
    )
    parser.add_argument(
        "--workflows",
        action="store_true",
        help="Verify one scheduled execution and a person-specific event wait. Archive both test workflows afterward.",
    )
    parser.add_argument(
        "--failover", action="store_true", help="Stop and restore the stack with the active PersonHog leader."
    )
    parser.add_argument(
        "--video-export",
        action="store_true",
        help="Export a synthetic recording and decode MP4, WebM and GIF files in a disposable container.",
    )
    parser.add_argument(
        "--subscription", action="store_true", help="Check a synthetic AI report through Temporal and isolated email."
    )
    parser.add_argument(
        "--report-export",
        action="store_true",
        help="Verify both private browsers, then check PNG and PDF downloads of synthetic reports.",
    )
    parser.add_argument(
        "--certutil", default="certutil", help="Path to the NSS certutil binary on the disposable lab host."
    )
    parser.add_argument(
        "--file-export",
        action="store_true",
        help="Compare a signed JSON Lines download with newly captured events and their HogQL results.",
    )
    parser.add_argument(
        "--livestream", action="store_true", help="Check live event delivery and heartbeats on each active app origin."
    )
    parser.add_argument(
        "--temporal",
        action="store_true",
        help="Resume a test workflow on another app. With --failover, also stop and restore Temporal node 1.",
    )
    parser.add_argument(
        "--capture-failover",
        choices=PREFIXES,
        help="Stop one primary event capture process and verify delivery through its standby and the other host.",
    )
    parser.add_argument(
        "--cache-failover", choices=CACHES, help="Stop and restore a primary while checking the original app session."
    )
    parser.add_argument(
        "--analytics", action="store_true", help="Compare seven project analytics results with 13 synthetic events."
    )
    parser.add_argument(
        "--definitions", action="store_true", help="Check group types, event and property edits, tags and query counts."
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    probe = AppProbe(args.directory.resolve(), args.project, args.lab_address, args.sudo)
    if args.temporal:
        probe.temporal(args.failover)
    probe.exercise(
        args.failover,
        livestream=args.livestream,
        cache=args.cache_failover,
        capture_host=args.capture_failover,
        file_export=args.file_export,
        video_export=args.video_export,
        report_export=args.report_export,
        subscription=args.subscription,
        analytics=args.analytics,
        definitions=args.definitions,
        certutil=args.certutil,
        workflows=args.workflows,
        realtime_cohorts=args.realtime_cohorts,
        cohort_failover=args.cohort_failover,
    )
    logger.info("App probe passed.")


if __name__ == "__main__":
    main()

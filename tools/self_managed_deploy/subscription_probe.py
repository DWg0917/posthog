"""Verify a manual AI report against captured events, delivery history and an internal SMTP receiver."""

import re
import json
import logging
import subprocess
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from tools.self_managed_deploy.chat_fixture import REPORT_ANSWER, REPORT_PROMPT
from tools.self_managed_deploy.cluster_probe import wait_for
from tools.self_managed_deploy.event_probe import capture_batch, query_by_id
from tools.self_managed_deploy.subscription_lab import SENDERS, require_subscription_fixture

if TYPE_CHECKING:
    from tools.self_managed_deploy.app_probe import AppProbe

logger = logging.getLogger(__name__)

_VERIFY_CLIENT = """
import os, sys, smtplib, ssl
prefix=sys.argv[1]
host=prefix+"lab-smtp"
if (os.environ.get("EMAIL_HOST")!=host or os.environ.get("EMAIL_PORT")!="2465"
    or os.environ.get("EMAIL_USE_SSL")!="true" or os.environ.get("EMAIL_USE_TLS")!="false"
    or os.environ.get("POSTHOG_TRANSACTIONAL_EMAIL_API_KEY")
    or os.environ.get("AI_GATEWAY_URL")!="http://"+prefix+"lab-chat:8080/v1"
    or os.environ.get("SELF_MANAGED_AI_PROVIDER")!="fixture"):
    raise SystemExit("Unexpected lab delivery configuration.")
with smtplib.SMTP_SSL(host,2465,timeout=5,context=ssl.create_default_context()) as smtp:
    if smtp.noop()[0] != 250:
        raise SystemExit("The test mailbox is unavailable.")
"""


def _check_networks(app: "AppProbe", prefixes: tuple[str, ...]) -> None:
    config = json.loads((app.lab.directory / "app.json").read_text())
    require_subscription_fixture(config)
    network_names = set()
    for prefix in prefixes:
        for name in (*SENDERS, "lab-mail", "lab-smtp", "lab-chat"):
            service = prefix + name
            container = app.compose("ps", "-q", "--status", "running", service).strip()
            networks = json.loads(
                subprocess.check_output(
                    [
                        *app.docker,
                        "inspect",
                        "--type",
                        "container",
                        "--format",
                        "{{json .NetworkSettings.Networks}}",
                        container,
                    ],
                    text=True,
                    timeout=10,
                )
            )
            if not networks:
                raise RuntimeError("Missing test network.")
            network_names.update(networks)
    for network in network_names:
        if (
            subprocess.check_output(
                [*app.docker, "network", "inspect", "--format", "{{.Internal}}", network], text=True, timeout=10
            ).strip()
            != "true"
        ):
            raise RuntimeError("Run subscription checks on internal Docker networks only.")
    for prefix in prefixes:
        for name in SENDERS:
            app.compose("exec", "-T", prefix + name, "python", "-IB", "-c", _VERIFY_CLIENT, prefix)


def _ready(app: "AppProbe", events: list[dict]) -> bool:
    people = {}
    for event in events:
        rows = query_by_id(
            app.lab,
            app.team,
            UUID(event["uuid"]),
            """
            SELECT event, distinct_id, person_id, JSONExtractString(properties, 'Region') AS region
            FROM posthog.events WHERE team_id={team:Int64} AND uuid={marker:UUID}
            AND timestamp > now()-INTERVAL 2 DAY LIMIT 2
        """,
        )
        if not rows:
            return False
        row = rows[0]
        if (
            len(rows) != 1
            or row["event"] != event["event"]
            or row["distinct_id"] != event["distinct_id"]
            or row["region"] != "pilot"
        ):
            raise RuntimeError("Unexpected report event.")
        person = UUID(row["person_id"])
        if not person.int or people.setdefault(row["distinct_id"], person) != person:
            raise RuntimeError("Inconsistent report identity.")
    return len(set(people.values())) == 2


def _delivered(data: dict, subscription: int, email: str, prompt: str) -> bool:
    rows = data["results"]
    if not rows:
        return False
    if len(rows) != 1 or data.get("next"):
        raise RuntimeError("Expected one manual report.")
    row = rows[0]
    if row["status"] == "starting":
        return False
    recipients = row["recipient_results"]
    if (
        row["subscription"] != subscription
        or row["trigger_type"] != "manual"
        or row["status"] != "completed"
        or row["target_type"] != "email"
        or row["ai_report_prompt"] != prompt
        or row["ai_report"] != REPORT_ANSWER
        or len(recipients) != 1
        or recipients[0]["recipient"] != email
        or recipients[0]["status"] != "success"
    ):
        raise RuntimeError("The report or its recipient did not match the test delivery.")
    return True


class _Paragraphs(HTMLParser):
    def __init__(self, source: str) -> None:
        super().__init__()
        self.values: list[str] = []
        self._current: list[str] | None = None
        self._ignored = 0
        self.feed(source)
        self.close()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"head", "script", "style", "template"}:
            self._ignored += 1
        elif tag == "p" and not self._ignored:
            self._current = []

    def handle_endtag(self, tag: str) -> None:
        if tag in {"head", "script", "style", "template"}:
            self._ignored = max(0, self._ignored - 1)
        elif tag == "p" and not self._ignored and self._current is not None:
            self.values.append("".join(self._current).strip())
            self._current = None

    def handle_data(self, data: str) -> None:
        if self._current is not None and not self._ignored:
            self._current.append(data)


def _messages(app: "AppProbe", prefixes: tuple[str, ...]) -> list[dict]:
    return [
        message
        for prefix in prefixes
        for message in json.loads(
            app.compose("exec", "-T", prefix + "lab-mail", "wget", "-qO-", "http://127.0.0.1:1080/email")
        )
    ]


def _verification_code(messages: list[dict], previous: set[str], email: str) -> str | None:
    matches = [
        row
        for row in messages
        if row["id"] not in previous
        and row.get("subject") == "Verify your email address"
        and any(to.get("address") == email for to in row.get("to", []))
    ]
    if not matches:
        return None
    message = matches[0]
    codes = [part for part in _Paragraphs(message.get("html") or "").values if re.fullmatch("[0-9]{6}", part)]
    if len(matches) != 1 or len(message["to"]) != 1 or message.get("cc") or message.get("bcc") or len(codes) != 1:
        raise RuntimeError("Expected one fresh verification message for just the test administrator.")
    return codes[0]


def lab_login(app: "AppProbe", *, create: bool) -> tuple[int, str]:
    prefixes = ("", "second-")
    _check_networks(app, prefixes)
    previous = {row["id"] for row in _messages(app, prefixes)}

    def receive(email: str) -> str:
        code = None

        def arrived() -> bool:
            nonlocal code
            code = _verification_code(_messages(app, prefixes), previous, email)
            return code is not None

        wait_for("Received the lab administrator's verification message.", arrived, 30)
        if code is None:
            raise RuntimeError("Missing lab verification code.")
        return code

    return app.pilot.login(create, verification_code=receive)


def _received(messages: list[dict], email: str, title: str) -> bool:
    matches = [m for m in messages if any(r["address"] == email for r in m.get("to", []))]
    if not matches:
        return False
    message = matches[0]
    if (
        len(matches) != 1
        or len(message["to"]) != 1
        or message.get("subject") != "PostHog AI report - " + title
        or REPORT_ANSWER not in _Paragraphs(message.get("html") or "").values
    ):
        raise RuntimeError("Expected one report with the correct recipient, subject and rendered comparison.")
    return True


def check_subscription(app: "AppProbe", token: str, prefixes: tuple[str, ...]) -> None:
    if not prefixes or not set(prefixes) <= {"", "second-"}:
        raise ValueError("Expected isolated application hosts.")
    _check_networks(app, prefixes)
    marker = uuid4().hex
    event_name = "pilot_report_" + marker
    email = f"report-{marker}@example.com"
    title = "Pilot " + marker
    prompt = REPORT_PROMPT + event_name
    now = datetime.now(UTC)
    events = [
        {
            "uuid": str(uuid4()),
            "event": event_name,
            "distinct_id": event_name + suffix,
            "timestamp": (now - timedelta(hours=hours)).isoformat(timespec="milliseconds"),
            "properties": {"Region": "pilot", "$process_person_profile": True, "$set": {"report_pilot": marker}},
        }
        for hours, suffix in [(36, "-a"), (6, "-a"), (4, "-b"), (2, "-b")]
    ]
    capture_batch(app.pilot, token, events)
    wait_for("Verified four input events and two identities.", lambda: _ready(app, events))
    base = f"/api/projects/{app.team}/subscriptions/"
    created = app.pilot.request(
        base,
        {
            "title": title,
            "prompt": prompt,
            "target_type": "email",
            "target_value": email,
            "frequency": "daily",
            "interval": 1,
            "start_date": (now + timedelta(days=2)).isoformat(timespec="seconds"),
            "enabled": True,
            "send_test_now": False,
        },
    ).json()
    subscription = int(created["id"])
    url = base + f"{subscription}/"
    try:
        if created["resource_type"] != "ai_prompt" or created["target_value"] != email or not created["enabled"]:
            raise RuntimeError("Unexpected test subscription.")
        if app.pilot.request(url + "test-delivery/", {}).status_code != 202:
            raise RuntimeError("The manual delivery did not start.")
        wait_for(
            "Verified the Temporal delivery, saved report and recipient.",
            lambda: _delivered(app.pilot.request(url + "deliveries/").json(), subscription, email, prompt),
            180,
        )

        def inbox() -> bool:
            return _received(_messages(app, prefixes), email, title)

        wait_for("Verified one HTML email with the expected comparison in the isolated mailboxes.", inbox, 30)
    finally:
        updated = app.pilot.request(url, {"enabled": False, "send_test_now": False}, method="PATCH").json()
        if updated["enabled"]:
            raise RuntimeError("The lab subscription is still active.")
        logger.info("Disabled synthetic subscription %d.", subscription)

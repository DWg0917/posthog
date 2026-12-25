"""Verify the HTTPS endpoint of the private pilot or the isolated cluster lab."""

import os
import re
import json
import stat
import time
import logging
import secrets
import argparse
import ipaddress
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import requests

from tools.self_managed_deploy.metric_probe import check_metric, check_query_languages
from tools.self_managed_deploy.pilot import PILOT_PORT

logger = logging.getLogger(__name__)
ORIGIN = f"https://localhost:{PILOT_PORT}"
REQUIRED = ("django", "redis", "plugins", "celery", "clickhouse", "kafka", "db", "object_storage")


def credentials(directory: Path, *, create: bool) -> dict[str, str]:
    path = directory / "test-admin.json"
    parent = directory.stat()
    if parent.st_mode & 0o077 or parent.st_uid != os.getuid():
        raise ValueError("The pilot directory must be private and owned by the current user.")
    if create and not path.exists():
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
            json.dump(
                {"email": f"pilot-{secrets.token_hex(6)}@example.com", "password": secrets.token_urlsafe(36) + "2%aA"},
                output,
            )
    meta = path.lstat()
    if not stat.S_ISREG(meta.st_mode) or meta.st_mode & 0o077 or meta.st_uid != os.getuid():
        raise ValueError("Expected a private test account file owned by the current user.")
    return json.loads(path.read_text())


class LabTLSAdapter(requests.adapters.HTTPAdapter):
    def init_poolmanager(self, connections: int, maxsize: int, block: bool = False, **kwargs: Any) -> None:
        super().init_poolmanager(
            connections,
            maxsize,
            block=block,
            server_hostname="lab.example.com",
            assert_hostname="lab.example.com",
            **kwargs,
        )


class Pilot:
    def __init__(self, directory: Path, lab_address: ipaddress.IPv4Address | None = None):
        self.directory = directory
        self.is_cluster_lab = lab_address is not None
        self.client = requests.Session()
        self.client.trust_env = False
        origin = ORIGIN
        self.endpoint = ORIGIN
        self.client.verify = str(directory / "pilot-ca.pem")
        if lab_address:
            cluster = json.loads((directory / "compose.json").read_text())
            network = cluster["networks"]["default"]
            if (
                not (
                    cluster.get("name") == "posthog-cluster-lab"
                    or (
                        re.fullmatch(r"posthog-cluster-lab[1-9][0-9]*", cluster.get("name", ""))
                        and {"host-infra", "host-kafka", "host-ch-1"} <= cluster.get("services", {}).keys()
                        and cluster["services"].get("kafka-broker", {}).get("network_mode") == "service:host-kafka"
                    )
                )
                or not network.get("internal")
                or not lab_address.is_private
                or lab_address not in ipaddress.ip_network(network["ipam"]["config"][0]["subnet"])
            ):
                raise ValueError("The test load balancer must be on the isolated lab network.")
            origin = "https://lab.example.com"
            self.endpoint = f"https://{lab_address}"
            self.client.headers["Host"] = "lab.example.com"
            self.client.verify = str(directory / "lab-ca.pem")
            self.client.mount(self.endpoint, LabTLSAdapter())
        self.client.headers.update({"Origin": origin, "Referer": f"{origin}/"})

    def request(
        self,
        path: str,
        data: dict[str, Any] | list[dict[str, Any]] | None = None,
        *,
        method: str | None = None,
        timeout: int = 35,
        allow_verification: bool = False,
        **kwargs: Any,
    ) -> requests.Response:
        headers = kwargs.pop("headers", {})
        csrf = self.client.cookies.get("posthog_csrftoken")
        if csrf:
            headers["X-CSRFToken"] = csrf
        response = self.client.request(
            method or ("GET" if data is None else "POST"),
            self.endpoint + path,
            json=data,
            headers=headers,
            timeout=timeout,
            allow_redirects=False,
            **kwargs,
        )
        if (
            allow_verification
            and path == "/api/login/"
            and response.status_code == 401
            and response.json().get("code") == "verify_email_pending"
        ):
            return response
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"HTTP {response.status_code} on {path}")
        return response

    def login(self, create: bool, *, verification_code: Callable[[str], str] | None = None) -> tuple[int, str]:
        preflight = self.request("/_preflight").json()
        unhealthy = [key for key in REQUIRED if preflight.get(key) is not True]
        if unhealthy or preflight.get("cloud") is not False:
            raise RuntimeError(f"Expected a healthy self-managed pilot. Failed checks {unhealthy}")
        initial = preflight.get("initiated") is False
        if initial and not create:
            raise RuntimeError("No user exists. To create the first administrator, add --create-admin.")
        if verification_code and not self.is_cluster_lab:
            raise ValueError("Use test email verification only in the isolated cluster lab.")
        account = credentials(self.directory, create=initial and create)
        if verification_code and not re.fullmatch(r"pilot-[a-f0-9]{12}@example\.com", account["email"]):
            raise ValueError("Expected a generated test administrator.")

        def verify(user: str) -> None:
            if verification_code is None:
                raise RuntimeError("Missing test mailbox.")
            result = self.request(
                "/api/users/verify_email/", {"uuid": str(UUID(user)), "code": verification_code(account["email"])}
            ).json()
            if result.get("success") is not True or result.get("requires_2fa"):
                raise RuntimeError("The lab administrator's email verification is incomplete.")

        if initial:
            self.request("/signup")
            signup = self.request(
                "/api/signup/",
                {**account, "first_name": "Pilot", "last_name": "Operator", "organization_name": "Pilot Workspace"},
            )
            if verification_code and signup.json().get("is_email_verified") is False:
                verify(signup.json()["uuid"])
            self.client.cookies.clear()
        self.request("/login")
        login = self.request("/api/login/", account, allow_verification=bool(verification_code) and not initial)
        if login.status_code == 401:
            verify(login.json()["detail"])
        me = self.request("/api/users/@me/").json()
        if verification_code and (me["email"] != account["email"] or me.get("is_email_verified") is not True):
            raise RuntimeError("Expected the verified test administrator.")
        org = self.request("/api/organizations/@current/").json()
        if not me["is_staff"] or org["membership_level"] != 15:
            raise RuntimeError("The test account must be the administrator and organization owner.")
        features = org["available_product_features"]
        if not features or len({feature["key"] for feature in features}) != len(features):
            raise RuntimeError("Expected a local feature catalog with unique keys.")
        settings = {
            f["key"]: (f.get("unit"), f.get("limit"))
            for f in features
            if f.get("unit") is not None or f.get("limit") is not None
        }
        if settings != {"session_replay_data_retention": ("months", 60)}:
            raise RuntimeError("Expected all recording periods and no usage caps.")
        team = me["team"]
        self.request(f"/project/{team['id']}/home")
        logger.info("Confirmed eight dependencies, administrator access and %d local features.", len(features))
        return team["id"], team["api_token"]

    def capture(self, token: str, marker: str) -> None:
        bearer = {"Authorization": f"Bearer {token}"}
        for name in ("pilot_legacy", "pilot_v1", "$exception"):
            now = datetime.now(UTC).isoformat(timespec="milliseconds")
            event_id = str(uuid4())
            properties: dict[str, Any] = {"source": "pilot", "run": marker, "Region": "test", "amount": 17}
            if name == "$exception":
                properties["$exception_list"] = [
                    {
                        "type": "PilotSmokeException",
                        "value": marker,
                        "mechanism": {"handled": True, "synthetic": True},
                        "stacktrace": {"type": "raw", "frames": []},
                    }
                ]
            event = {
                "event": name,
                "timestamp": now,
                "uuid": event_id,
                "distinct_id": f"pilot-{marker}",
                "properties": properties,
            }
            if name == "pilot_v1":
                response = self.request(
                    "/i/v1/analytics/events",
                    {"created_at": now, "batch": [event]},
                    headers={
                        **bearer,
                        "PostHog-Sdk-Info": "posthog-pilot/1.0",
                        "PostHog-Request-Id": str(uuid4()),
                        "PostHog-Request-Timestamp": now,
                        "PostHog-Attempt": "1",
                    },
                ).json()
                if response["results"][event_id]["result"] not in ("ok", "warning"):
                    raise RuntimeError("The capture service did not accept the event.")
            else:
                self.request("/capture/", {"api_key": token, **event})
        self.capture_log(token, marker)

    def capture_log(self, token: str, marker: str, *, service: str = "pilot") -> None:
        record = {
            "timeUnixNano": str(time.time_ns()),
            "severityText": "INFO",
            "severityNumber": 9,
            "body": {"stringValue": marker},
        }
        resource = {
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
            "scopeLogs": [{"scope": {"name": "pilot"}, "logRecords": [record]}],
        }
        self.request("/i/v1/logs", {"resourceLogs": [resource]}, headers={"Authorization": f"Bearer {token}"})

    def check_replay(self, team: int, token: str, marker: str) -> str:
        environment = self.request(f"/api/environments/{team}/").json()
        if not environment["session_recording_opt_in"]:
            raise RuntimeError("Enable replay on this test project before checking playback.")
        recording = str(uuid4())
        start = int(time.time() * 1000) - 2200
        text = {"type": 3, "id": 4, "textContent": marker}
        body = {"type": 2, "id": 3, "tagName": "body", "attributes": {}, "childNodes": [text]}
        html = {"type": 2, "id": 2, "tagName": "html", "attributes": {}, "childNodes": [body]}
        doc = {"type": 0, "id": 1, "childNodes": [html]}
        snapshots = [
            {"type": 4, "timestamp": start, "data": {"href": "https://example.com/test", "width": 1365, "height": 768}},
            {"type": 2, "timestamp": start + 1000, "data": {"node": doc, "initialOffset": {"left": 0, "top": 0}}},
            {"type": 3, "timestamp": start + 2000, "data": {"source": 2, "type": 2, "id": 3, "x": 90, "y": 90}},
        ]
        self.request(
            "/s/",
            [
                {
                    "token": token,
                    "event": "$snapshot",
                    "distinct_id": f"pilot-{marker}",
                    "$session_id": recording,
                    "properties": {
                        "$session_id": recording,
                        "$window_id": str(uuid4()),
                        "$snapshot_source": "web",
                        "$snapshot_data": snapshots,
                    },
                }
            ],
        )
        path = f"/api/projects/{team}/session_recordings"
        params = {"session_ids": json.dumps([recording]), "date_from": "-1d"}
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            rows = self.request(path, params=params).json()["results"]
            if any(row["id"] == recording for row in rows):
                endpoint = f"{path}/{recording}/snapshots"
                sources = self.request(endpoint).json()["sources"]
                for source in sources:
                    if source["source"] != "blob_v2":
                        continue
                    key = source["blob_key"]
                    block = self.request(
                        endpoint, params={"source": "blob_v2", "start_blob_key": key, "end_blob_key": key}
                    )
                    for line in block.content.splitlines():
                        if marker in json.dumps(json.loads(line)):
                            logger.info("Confirmed replay list, storage and playback of the synthetic page text.")
                            return recording
            time.sleep(3)
        raise TimeoutError("No matching snapshot text in replay playback.")

    def check_flag(self, team: int, token: str, marker: str) -> None:
        path = f"/api/projects/{team}/feature_flags/"
        key = f"pilot-test-{marker}"
        flag = self.request(
            path, {"key": key, "filters": {"groups": [{"properties": [], "rollout_percentage": 100}]}}
        ).json()
        detail = f"{path}{flag['id']}/"
        try:
            identity = {"distinct_id": f"pilot-{marker}"}
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                result = self.request("/flags/", {"token": token, **identity}, params={"v": 2}).json()
                if result.get("flags", {}).get(key, {}).get("enabled") is True:
                    break
                time.sleep(2)
            else:
                raise TimeoutError("The test feature flag did not reach the SDK endpoint.")
            if self.request(f"{detail}test_evaluation/", identity).json().get("result") is not True:
                raise RuntimeError("The test flag result differs between the API and SDK.")
            logger.info("Confirmed feature flag propagation and test evaluation.")
        finally:
            self.request(detail, {"deleted": True}, method="PATCH")

    def capture_trace(self, token: str, marker: str, *, service: str = "pilot") -> str:
        trace_id = uuid4().hex
        start = time.time_ns()
        span = {
            "traceId": trace_id,
            "spanId": uuid4().hex[:16],
            "name": f"pilot-{marker}",
            "kind": 1,
            "startTimeUnixNano": str(start),
            "endTimeUnixNano": str(start + 1_000_000),
            "status": {"code": 1},
        }
        resource = {
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
            "scopeSpans": [{"scope": {"name": "pilot"}, "spans": [span]}],
        }
        self.request("/i/v1/traces", {"resourceSpans": [resource]}, headers={"Authorization": f"Bearer {token}"})
        return trace_id

    def check(self, create: bool, *, replay: bool = False, flags: bool = False) -> None:
        team, token = self.login(create)
        self.check_project(team, token, replay=replay, flags=flags)

    def check_project(self, team: int, token: str, *, replay: bool, flags: bool) -> None:
        root = f"/api/projects/{team}"
        marker = str(uuid4())
        date_range = {"date_from": (datetime.now(UTC) - timedelta(minutes=1)).isoformat()}
        self.capture(token, marker)
        trace_id = self.capture_trace(token, marker)
        names = ("pilot_legacy", "pilot_v1", "$exception")
        pending = set(names)
        deadline = time.monotonic() + 180
        while pending and time.monotonic() < deadline:
            for name in tuple(pending):
                events = self.request(f"{root}/events/", params={"event": name, "limit": 50}).json()["results"]
                for event in events:
                    properties = event["properties"]
                    if properties.get("run") != marker:
                        continue
                    if (
                        event["distinct_id"] != f"pilot-{marker}"
                        or properties.get("Region") != "test"
                        or properties.get("amount") != 17
                    ):
                        raise RuntimeError(f"Stored identity or properties did not match for {name}.")
                    pending.discard(name)
            if pending:
                time.sleep(2)
        if pending:
            raise TimeoutError(f"Missing events {sorted(pending)}")
        query = {
            "kind": "HogQLQuery",
            "query": (
                "SELECT event, properties.Region, toInt(properties.amount), count() FROM events "
                "WHERE properties.run = {marker} GROUP BY event, properties.Region, properties.amount"
            ),
            "values": {"marker": marker},
        }
        result = self.request(f"{root}/query/", {"query": query, "refresh": "force_blocking"}).json()
        if sorted(result["results"]) != sorted([[name, "test", 17, 1] for name in names]):
            raise RuntimeError("Event properties or counts differed in HogQL.")
        logger.info("Confirmed legacy capture, v1 capture and exception properties using the event API and HogQL.")
        for path, body in [
            ("tracing/spans/query", {"query": {"dateRange": date_range, "traceId": trace_id, "limit": 1}}),
            ("logs/query", {"query": {"dateRange": date_range, "searchTerm": marker, "limit": 1}}),
            (
                "error_tracking/query/issues",
                {
                    "status": "all",
                    "filterTestAccounts": False,
                    "dateRange": date_range,
                    "searchQuery": marker,
                    "limit": 1,
                },
            ),
        ]:
            while time.monotonic() < deadline:
                rows = self.request(f"{root}/{path}", body).json()["results"]
                if rows and (path == "error_tracking/query/issues" or marker in json.dumps(rows)):
                    logger.info("Found the test record via %s", path)
                    break
                time.sleep(2)
            else:
                raise TimeoutError(f"No matching record via {path}")
        if self.is_cluster_lab:
            check_metric(self, team, token, marker)
            if "snuffle" in json.loads((self.directory / "app.json").read_text())["services"]:
                check_query_languages(self, team, marker)
        if replay:
            self.check_replay(team, token, marker)
        if flags:
            self.check_flag(team, token, marker)
        logger.info("Pilot passed. Project %d, run %s", team, marker)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--create-admin", action="store_true", help="Create the first owner on a new test instance.")
    parser.add_argument(
        "--lab-address", type=ipaddress.IPv4Address, help="Private IP of the cluster lab load balancer."
    )
    parser.add_argument("--replay", action="store_true", help="Check playback on a test project with replay enabled.")
    parser.add_argument("--flags", action="store_true", help="Create, evaluate and archive a synthetic feature flag.")
    parser.add_argument(
        "--subscription-lab", metavar="PROJECT", help="Use both isolated mailboxes for test email verification."
    )
    parser.add_argument("--sudo", action="store_true", help="Run the lab mailbox checks with non-interactive sudo.")
    args = parser.parse_args()
    if args.subscription_lab:
        from tools.self_managed_deploy.app_probe import AppProbe
        from tools.self_managed_deploy.subscription_probe import lab_login

        if not args.lab_address:
            parser.error("--subscription-lab requires --lab-address.")
        app = AppProbe(args.directory.resolve(), args.subscription_lab, args.lab_address, args.sudo)
        team, token = lab_login(app, create=args.create_admin)
        app.pilot.check_project(team, token, replay=args.replay, flags=args.flags)
    else:
        Pilot(args.directory.resolve(), args.lab_address).check(args.create_admin, replay=args.replay, flags=args.flags)


if __name__ == "__main__":
    main()

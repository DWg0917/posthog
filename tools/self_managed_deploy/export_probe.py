"""Exercise authenticated batch export, object storage and download through the isolated load balancer."""

from __future__ import annotations

import json
import time
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

from tools.self_managed_deploy.cluster_probe import wait_for

if TYPE_CHECKING:
    from tools.self_managed_deploy.cluster_probe import Lab
    from tools.self_managed_deploy.pilot_smoke import Pilot

logger = logging.getLogger(__name__)
COUNT = 18


@dataclass(frozen=True, kw_only=True, slots=True)
class PendingExport:
    team: int
    marker: str
    run: UUID
    expected: dict[str, int]

    @property
    def path(self) -> str:
        return f"/api/projects/{self.team}/file_download_batch_exports/{self.run}/"

    def definition_visible(self, pilot: Pilot) -> bool:
        name = f"pilot_export_{self.marker[:12]}"
        page = pilot.request(f"/api/projects/{self.team}/event_definitions/", params={"search": name}).json()
        rows = [row for row in page["results"] if row["name"] == name]
        if not rows:
            return False
        if len(rows) != 1 or rows[0].get("enforcement_mode") != "allow" or not rows[0].get("last_seen_at"):
            raise RuntimeError("Expected a single, recently ingested event definition with the default policy.")
        return True

    def check_row(self, row: dict, seen: set[str]) -> None:
        event_id = row.get("uuid")
        sequence = self.expected.get(event_id)
        properties = row.get("properties")
        if isinstance(properties, str):
            properties = json.loads(properties)
        if (
            sequence is None
            or event_id in seen
            or row.get("event") != f"pilot_export_{self.marker[:12]}"
            or row.get("distinct_id") != f"export-{self.marker}-{sequence}"
            or not isinstance(properties, dict)
            or properties.get("run") != self.marker
            or properties.get("Region") != "华南"
            or type(properties.get("seq")) is not int
            or properties["seq"] != sequence
        ):
            raise RuntimeError("Unexpected, duplicate or changed event in the download.")
        seen.add(event_id)

    def download_path(self, location: str) -> str:
        url = urlsplit(location)
        params = parse_qs(url.query)
        if (
            url.scheme != "https"
            or url.netloc != "lab.example.com"
            or not url.path.startswith("/posthog-files/batch-exports/")
            or f"/{self.run}/" not in url.path
            or url.fragment
            or not params.get("X-Amz-Signature")
            or not 0 < int(params.get("X-Amz-Expires", ["0"])[0]) <= 3600
        ):
            raise RuntimeError("Expected a short-lived download on the lab's own files route.")
        return url.path + "?" + url.query


def export_source_ready(
    lab: Lab, team: int, name: str, expected: dict[str, int], start: datetime, end: datetime
) -> bool:
    data = lab.compose(
        "exec",
        "-T",
        f"clickhouse-{lab.probe_node}",
        "clickhouse-client",
        f"--param_team={team}",
        f"--param_name={name}",
        f"--param_start={start.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}",
        f"--param_end={end.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}",
        "--format",
        "JSONEachRow",
        "--query",
        """
        SELECT uuid
        FROM posthog.distributed_events_recent
        WHERE team_id = {team:Int64} AND event = {name:String}
          AND inserted_at >= {start:DateTime64(3, 'UTC')}
          AND inserted_at < {end:DateTime64(3, 'UTC')}
        """,
    )
    found = [json.loads(line)["uuid"] for line in data.splitlines()]
    unique = set(found)
    if len(unique) != len(found) or unique - expected.keys():
        raise RuntimeError("Unexpected or duplicate event in the batch export source.")
    return len(found) == len(expected)


def start_export(pilot: Pilot, lab: Lab, team: int, token: str) -> PendingExport:
    marker = uuid4().hex
    name = f"pilot_export_{marker[:12]}"
    expected = {str(uuid4()): i for i in range(COUNT)}
    start = datetime.now(UTC) - timedelta(minutes=2)
    root = f"/api/projects/{team}"
    for event_id, i in expected.items():
        pilot.request(
            "/capture/",
            {
                "api_key": token,
                "uuid": event_id,
                "event": name,
                "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds"),
                "distinct_id": f"export-{marker}-{i}",
                "properties": {"run": marker, "seq": i, "Region": "华南"},
            },
        )
    query = {
        "kind": "HogQLQuery",
        "query": "SELECT toString(uuid), distinct_id, properties.Region, toInt(properties.seq) FROM events WHERE properties.run = {marker} AND event = {name}",
        "values": {"marker": marker, "name": name},
    }
    wanted = sorted([event_id, f"export-{marker}-{i}", "华南", i] for event_id, i in expected.items())
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        rows = pilot.request(f"{root}/query/", {"query": query, "refresh": "force_blocking"}).json()["results"]
        if len(rows) >= len(expected):
            if sorted(rows) != wanted:
                raise RuntimeError("HogQL returned unexpected export events or properties.")
            break
        time.sleep(2)
    else:
        raise TimeoutError("Export events did not reach ClickHouse.")
    while time.monotonic() < deadline:
        end = datetime.now(UTC)
        if export_source_ready(lab, team, name, expected, start, end):
            break
        time.sleep(2)
    else:
        raise TimeoutError("The recent table did not receive every export event within the time window.")
    body = {
        "model": "events",
        "file": {"format": "JSONLines", "compression": None},
        "include": [name],
        "data_interval_start": start.isoformat(timespec="milliseconds"),
        "data_interval_end": end.isoformat(timespec="milliseconds"),
    }
    response = pilot.request(f"{root}/file_download_batch_exports/", body)
    if response.status_code != 202:
        raise RuntimeError("The file download task was not accepted.")
    run = UUID(response.json()["id"])
    logger.info("Confirmed %d events in HogQL and the export source, then started export %s.", COUNT, run)
    return PendingExport(team=team, marker=marker, run=run, expected=expected)


def verify_download(pilot: Pilot, export: PendingExport) -> None:
    import requests

    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        result = pilot.request(export.path).json()
        if result["status"] not in ("Starting", "Running"):
            break
        time.sleep(3)
    else:
        raise TimeoutError("The file download did not complete.")
    if (
        result["status"] != "Completed"
        or not result.get("files")
        or result.get("records_completed") != len(export.expected)
    ):
        raise RuntimeError(
            f"Export {result['status']} reported {result.get('records_completed')} records and "
            f"{len(result.get('files') or [])} files, expected {len(export.expected)} records in at least one file."
        )
    seen: set[str] = set()
    for part in result["files"]:
        path = f"{export.path}download/{UUID(part)}/"
        redirect = pilot.client.get(pilot.endpoint + path, allow_redirects=False, timeout=20)
        if redirect.status_code != 302 or redirect.headers.get("Cache-Control") != "no-store":
            raise RuntimeError("Expected a download redirect that cannot be cached.")
        path = export.download_path(redirect.headers["Location"])
        try:
            with pilot.client.get(pilot.endpoint + path, allow_redirects=False, timeout=30, stream=True) as response:
                if response.status_code != 200 or not response.headers.get("Content-Disposition", "").startswith(
                    "attachment"
                ):
                    raise RuntimeError(f"Expected a downloadable attachment. HTTP {response.status_code}.")
                for line in response.iter_lines():
                    export.check_row(json.loads(line), seen)
        except requests.RequestException:
            raise RuntimeError("Could not download the signed file.") from None
    if seen != export.expected.keys():
        raise RuntimeError("The exported file is missing events.")
    logger.info("Confirmed all %d exported event IDs, identities, sequences and Region values.", len(seen))
    wait_for("Confirmed the new event definition in the project catalog.", lambda: export.definition_visible(pilot), 90)

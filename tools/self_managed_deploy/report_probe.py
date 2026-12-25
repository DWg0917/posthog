"""Verify exported files using a disposable dashboard with a single known value."""

from __future__ import annotations

import logging
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING
from uuid import uuid4

from tools.self_managed_deploy.replay_probe import render_asset

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot

logger = logging.getLogger(__name__)

DECODE_FILE = """
import io,sys
data=io.BytesIO(sys.stdin.buffer.read())
kind,marker=sys.argv[1:]
if kind=="pdf":
    from pypdf import PdfReader
    pages=PdfReader(data,strict=True).pages
    if len(pages)!=1:
        raise ValueError("Expected one dashboard page")
    text="".join(pages[0].extract_text().split())
    if text.count(marker)<2 or "Tile"+marker not in text or "541239" not in text:
        raise ValueError("Missing dashboard, tile or value")
    print("Verified the dashboard title, tile and value in the PDF.")
else:
    from PIL import Image
    with Image.open(data,formats=["PNG"]) as image:
        if min(image.size)<200 or image.width*image.height>16000000:
            raise ValueError("Unexpected report dimensions")
        image.load()
        if sum(count>0 for count in image.convert("L").histogram())<16:
            raise ValueError("Expected a nonblank report")
        print(f"Decoded a {image.width} × {image.height} PNG.")
"""


def check_content(data: bytes, kind: str, marker: str, *, sudo: bool) -> None:
    args = ["sudo", "-n"] if sudo else []
    args += [
        "docker",
        "run",
        "--rm",
        "-i",
        "--pull",
        "never",
        "--network",
        "none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt",
        "no-new-privileges",
        "--memory",
        "512m",
        "--pids-limit",
        "64",
        "--cpus",
        "1",
        "--user",
        "10001:10001",
        "--entrypoint",
        "python",
        "private-posthog-app:local",
        "-IB",
        "-c",
        DECODE_FILE,
        kind,
        marker,
    ]
    result = subprocess.run(args, input=data, timeout=40, capture_output=True)
    if result.returncode or not result.stdout:
        raise RuntimeError(f"Could not verify the exported {kind} report.")
    logger.info("%s", result.stdout.decode().strip())


@contextmanager
def temporary_report_item(pilot: Pilot, path: str, name: str, **fields: object) -> Iterator[int]:
    response = pilot.request(path, {"name": name, **fields})
    item = response.json()
    identifier = item.get("id")
    if response.status_code != 201 or type(identifier) is not int or identifier <= 0 or item.get("name") != name:
        raise RuntimeError("The test report item did not match the request.")
    try:
        yield identifier
    finally:
        pilot.request(f"{path}{identifier}/", {"deleted": True}, method="PATCH")


def verify_reports(pilot: Pilot, team: int, *, sudo: bool) -> None:
    if not pilot.is_cluster_lab:
        raise ValueError("Use the isolated lab for report checks.")
    root = f"/api/projects/{team}"
    marker = "Report" + uuid4().hex[:10]
    query = {"kind": "DataVisualizationNode", "source": {"kind": "HogQLQuery", "query": "SELECT 541239 AS proof"}}
    with (
        temporary_report_item(pilot, root + "/dashboards/", marker) as dashboard,
        temporary_report_item(
            pilot, root + "/insights/", "Tile" + marker, dashboards=[dashboard], query=query
        ) as insight,
    ):
        for kind, source in [
            ("pdf", {"dashboard": dashboard}),
            ("png", {"insight": insight}),
            ("png", {"dashboard": dashboard}),
        ]:
            check_content(render_asset(pilot, team, kind, source), kind, marker, sudo=sudo)

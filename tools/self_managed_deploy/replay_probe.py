"""Exercise rendered asset downloads and decode synthetic recordings offline."""

from __future__ import annotations

import re
import json
import time
import logging
import subprocess
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot


logger = logging.getLogger(__name__)
FORMATS = {"mp4": "video/mp4", "webm": "video/webm", "gif": "image/gif"}
REPORT_FORMATS = {"png": "image/png", "pdf": "application/pdf"}
ASSET_FORMATS = FORMATS | REPORT_FORMATS
MAX_SAMPLE_BYTES = 16 * 1024 * 1024


def signed_path(location: str, team: int, asset: int, kind: str) -> str:
    url = urlsplit(location)
    query = parse_qs(url.query, keep_blank_values=True)
    try:
        (signed_at,) = query.get("X-Amz-Date", [])
        (ttl_text,) = query.get("X-Amz-Expires", [])
        if not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z", signed_at) or not re.fullmatch(r"[0-9]{1,4}", ttl_text):
            raise ValueError
        issued = datetime.strptime(signed_at, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC).timestamp()
    except ValueError:
        raise RuntimeError("Missing or invalid asset download lifetime.") from None
    age = time.time() - issued
    prefix = f"/posthog-files/exports/{kind}/team-{team}/task-{asset}/"
    filename = (
        r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
        if kind in REPORT_FORMATS
        else r"[a-zA-Z0-9_-]+\." + re.escape(kind)
    )
    if (
        kind not in ASSET_FORMATS
        or url.scheme != "https"
        or url.netloc != "lab.example.com"
        or url.fragment
        or not re.fullmatch(re.escape(prefix) + filename, url.path)
        or len(query.get("X-Amz-Signature", [])) != 1
        or not re.fullmatch("[a-f0-9]{64}", query["X-Amz-Signature"][0])
        or query.get("X-Amz-Algorithm") != ["AWS4-HMAC-SHA256"]
        or not 0 < int(ttl_text) <= 3600
        or not -60 <= age < int(ttl_text)
    ):
        raise RuntimeError("Expected a signed download for this project and export on the lab domain.")
    return url.path + "?" + url.query


def download(pilot: Pilot, team: int, asset: int, kind: str) -> bytes:
    path = f"/api/projects/{team}/exports/{asset}/content/?download=true"
    try:
        redirect = pilot.client.get(pilot.endpoint + path, allow_redirects=False, timeout=20)
        if redirect.status_code != 302:
            raise RuntimeError(f"Expected a signed asset redirect. HTTP {redirect.status_code}.")
        path = signed_path(redirect.headers.get("Location", ""), team, asset, kind)
        with pilot.client.get(pilot.endpoint + path, allow_redirects=False, stream=True, timeout=35) as response:
            if (
                response.status_code != 200
                or response.headers.get("Content-Type", "").split(";")[0] != ASSET_FORMATS[kind]
            ):
                raise RuntimeError(f"Expected a {kind} export. HTTP {response.status_code}.")
            data = bytearray()
            for chunk in response.iter_content(65536):
                if len(data) + len(chunk) > MAX_SAMPLE_BYTES:
                    raise RuntimeError("The synthetic asset exceeded the sample size budget.")
                data.extend(chunk)
            return bytes(data)
    except OSError:
        raise RuntimeError("Could not download the exported asset.") from None


def decode(sample: bytes, kind: str, *, sudo: bool) -> None:
    # MP4 may keep its index at the end of the file. Give ffprobe a seekable file in a private tmpfs.
    command = (
        "umask 077 && cat > /tmp/sample && exec ffprobe -v error -protocol_whitelist file "
        "-select_streams v:0 -count_frames -show_entries stream=codec_name,width,height,nb_read_frames "
        "-of json /tmp/sample"
    )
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
        "--cpus",
        "1",
        "--pids-limit",
        "96",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,nodev,size=20m,mode=1777",
        "--entrypoint",
        "sh",
        "private-posthog-replay:local",
        "-ec",
        command,
    ]
    result = subprocess.run(args, input=sample, capture_output=True, timeout=65)
    if result.returncode or result.stderr:
        raise RuntimeError(f"Could not decode the {kind} export.")
    streams = json.loads(result.stdout).get("streams", [])
    codecs = {"mp4": {"h264", "hevc"}, "webm": {"vp8", "vp9", "av1"}, "gif": {"gif"}}
    if len(streams) != 1 or streams[0].get("codec_name") not in codecs[kind]:
        raise RuntimeError(f"Missing or incorrect video stream in the {kind} export.")
    stream = streams[0]
    frames = str(stream.get("nb_read_frames", ""))
    if not frames.isdecimal() or int(frames) < 2 or min(stream.get("width", 0), stream.get("height", 0)) <= 0:
        raise RuntimeError(f"Expected multiple decodable frames in the {kind} export.")
    logger.info("Decoded %s frames of %s at %d × %d.", frames, kind, stream["width"], stream["height"])


def render_asset(pilot: Pilot, team: int, kind: str, source: dict) -> bytes:
    path = f"/api/projects/{team}/exports"
    mime = ASSET_FORMATS[kind]
    response = pilot.request(path, {**source, "export_format": mime}, timeout=85)
    asset = response.json().get("id")
    if response.status_code != 201 or type(asset) is not int or asset <= 0:
        raise RuntimeError(f"Unexpected {kind} export response.")
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        status = pilot.request(f"{path}/{asset}/").json()
        if (
            status.get("id") != asset
            or status.get("export_format") != mime
            or status.get("exception")
            or type(status.get("has_content")) is not bool
        ):
            raise RuntimeError(f"The {kind} export failed or returned an unexpected asset.")
        if status["has_content"]:
            return download(pilot, team, asset, kind)
        time.sleep(3)
    raise TimeoutError(f"Timed out waiting for the {kind} export.")


def verify_video_exports(pilot: Pilot, team: int, recording: str, *, sudo: bool) -> None:
    context = {"session_recording_id": recording, "width": 640, "height": 360, "recording_fps": 8, "playback_speed": 1}
    for kind in FORMATS:
        decode(render_asset(pilot, team, kind, {"export_context": context}), kind, sudo=sudo)

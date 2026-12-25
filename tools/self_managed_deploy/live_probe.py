"""Compare live events from every active application origin in the isolated lab."""

from __future__ import annotations

import json
import time
import logging
from collections.abc import Iterable
from contextlib import ExitStack
from typing import TYPE_CHECKING
from uuid import uuid4

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot

logger = logging.getLogger(__name__)
EVENT = "pilot_live"
COUNT = 18


def check_stream(lines: Iterable[bytes], marker: str, expected: dict[str, int], deadline: float) -> None:
    seen = set()
    for line in lines:
        if time.monotonic() > deadline:
            break
        if line == b": heartbeat" and seen == expected.keys():
            return
        if not line.startswith(b"data:"):
            continue
        event = json.loads(line[5:])
        properties = event["properties"]
        event_id = event["uuid"]
        if event_id not in expected and properties.get("run") != marker:
            continue
        if event_id in seen or event_id not in expected:
            raise RuntimeError("The live stream returned a duplicate or unexpected event.")
        sequence = expected[event_id]
        if (
            event["event"] != EVENT
            or event["distinct_id"] != f"live-{marker}-{sequence}"
            or properties.get("run") != marker
            or type(properties.get("seq")) is not int
            or properties["seq"] != sequence
        ):
            raise RuntimeError("The live stream changed a test event or its properties.")
        seen.add(event_id)
    raise RuntimeError(f"Expected {len(expected)} live events followed by a heartbeat. Received {len(seen)}.")


def verify_livestream(pilot: Pilot, team: int, token: str, origins: set[str]) -> None:
    jwt = pilot.request(f"/api/environments/{team}/").json().get("live_events_token")
    if not jwt:
        raise RuntimeError("The project did not issue a live events token.")
    marker = uuid4().hex
    expected = {str(uuid4()): index for index in range(COUNT)}
    with ExitStack() as stack:
        streams = {}
        for _ in range(len(origins) * 4):
            response = stack.enter_context(
                pilot.request(
                    "/livestream/events",
                    headers={
                        "Authorization": f"Bearer {jwt}",
                        "Accept": "text/event-stream",
                        "Accept-Encoding": "identity",
                    },
                    params={"eventType": EVENT, "columns": "run,seq"},
                    stream=True,
                )
            )
            origin = response.headers.get("X-Lab-Upstream")
            if origin not in origins or response.headers.get("Content-Type") != "text/event-stream":
                raise RuntimeError("Unexpected live event origin or content type.")
            if origin in streams:
                response.close()
                continue
            lines = response.iter_lines(chunk_size=1)
            if next(lines, None) != b": connected":
                raise RuntimeError("The live stream didn't acknowledge the connection.")
            streams[origin] = lines
            if streams.keys() == origins:
                break
        if streams.keys() != origins:
            raise RuntimeError("Failed to connect to every active live event origin.")
        for event_id, sequence in expected.items():
            pilot.request(
                "/capture/",
                {
                    "api_key": token,
                    "uuid": event_id,
                    "event": EVENT,
                    "distinct_id": f"live-{marker}-{sequence}",
                    "properties": {"run": marker, "seq": sequence},
                },
            )
        deadline = time.monotonic() + 45
        for origin, lines in streams.items():
            check_stream(lines, marker, expected, deadline)
            logger.info(
                "Confirmed %d unique events, their identities, properties and a heartbeat through %s.", COUNT, origin
            )

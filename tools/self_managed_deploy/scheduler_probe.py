"""Schedule one synthetic message into an unconsumed queue during a lab outage."""

import os
import sys
import json
import logging
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import UUID

if TYPE_CHECKING:
    from tools.self_managed_deploy.app_probe import AppProbe

logger = logging.getLogger(__name__)
TASK = "celery.accumulate"


def verify_delivery(marker: UUID, count: int, messages: list[str], ttl: int) -> None:
    if not 0 < ttl <= 45000:
        raise RuntimeError("The scheduler has no live 45-second lease.")
    if count != 1 or len(messages) != 1:
        raise RuntimeError(f"Expected one reservation and one message, found {count} and {len(messages)}.")
    message = json.loads(messages[0])
    headers = message["headers"]
    if (
        headers["task"] != TASK
        or headers["id"] != str(marker)
        or message["properties"]["delivery_info"]["routing_key"] != _queue(marker)
    ):
        raise RuntimeError("Unexpected task or queue in the scheduler probe.")


def _queue(marker: UUID) -> str:
    return "lab-beat-" + marker.hex


def _run(action: str, marker: UUID) -> None:
    from celery import Celery
    from celery.schedules import schedule
    from redbeat.schedulers import RedBeatSchedulerEntry, get_redis

    url = os.environ["CELERY_REDBEAT_REDIS_URL"]
    if (
        os.environ["SITE_URL"] != "https://lab.example.com"
        or urlsplit(url).hostname not in {"redis-router", "second-redis-router"}
        or os.environ.get("SELF_MANAGED_LOCAL_FEATURES") != "true"
    ):
        raise RuntimeError("The scheduler probe requires the private app lab.")
    app = Celery("lab_scheduler", broker=url, set_as_current=False, fixups=[])
    app.conf.update(redbeat_redis_url=url)
    client = get_redis(app)
    queue = _queue(marker)
    key = RedBeatSchedulerEntry.generate_key(app, queue)
    binding = "_kombu.binding." + queue
    ttl = client.pttl(app.redbeat_conf.lock_key)
    if action == "seed":
        if client.exists(key, queue, binding) or not 0 < ttl <= 45000:
            raise RuntimeError("The test queue already exists or the scheduler lock is absent.")
        period = timedelta(days=1)
        entry = RedBeatSchedulerEntry(
            name=queue,
            task=TASK,
            schedule=schedule(period, app=app),
            options={"queue": queue, "task_id": str(marker), "ignore_result": True},
            last_run_at=app.now() - period + timedelta(seconds=5),
            app=app,
        )
        entry.save()
        client.expire(key, 1800)
        return
    if action == "clear":
        with client.pipeline() as pipe:
            pipe.zrem(app.redbeat_conf.schedule_key, key)
            pipe.delete(key, queue, binding)
            pipe.execute()
        return
    if action != "check":
        raise ValueError("Unknown scheduler probe action.")
    entry = RedBeatSchedulerEntry.from_key(key, app=app)
    verify_delivery(marker, entry.total_run_count, client.lrange(queue, 0, 1), ttl)


def probe_scheduler(app: "AppProbe", action: str, marker: UUID, *, host: str | None = None) -> None:
    if host not in (None, "app-1", "app-2"):
        raise ValueError("Choose a lab scheduler.")
    second = host == "app-2" if host is not None else action == "check"
    service = "second-celery-beat" if second else "celery-beat"
    app.compose("exec", "-T", service, "python", "-IB", "-", action, str(marker), data=Path(__file__).read_text())
    logger.info("Scheduler probe %s passed.", action)


if __name__ == "__main__":
    _run(sys.argv[1], UUID(sys.argv[2]))

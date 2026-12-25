import logging
from typing import Any

from celery import Celery
from redbeat.schedulers import LUA_EXTEND_TO_SCRIPT, RedBeatScheduler, RedBeatSchedulerEntry, get_redis
from redis import exceptions as redis_errors

logger = logging.getLogger(__name__)


def _promotion_error(error: redis_errors.RedisError) -> bool:
    if isinstance(error, (redis_errors.AuthenticationError, redis_errors.AuthorizationError)):
        return False
    if isinstance(error, redis_errors.ResponseError):
        return isinstance(error, (redis_errors.ReadOnlyError, redis_errors.MasterDownError)) or str(error).startswith(
            "NOREPLICAS "
        )
    return isinstance(error, (redis_errors.ConnectionError, redis_errors.TimeoutError))


class SelfManagedScheduler(RedBeatScheduler):
    def __init__(self, app: Celery, **kwargs: Any) -> None:
        # Only the lock holder may reconcile static schedules, including after a rolling upgrade.
        kwargs["lazy"] = True
        super().__init__(app, **kwargs)
        if not self.lock_key:
            raise ValueError("Self-managed scheduling requires a RedBeat lock.")
        self._installed = False

    def _claim(self) -> bool:
        # Celery can suppress a Redis error in RedBeat's beat_init signal and enter tick without a lock.
        client = get_redis(self.app)
        lock = client.lock(self.lock_key, timeout=self.lock_timeout)
        lock.lua_extend = client.register_script(LUA_EXTEND_TO_SCRIPT)
        if not lock.acquire(blocking=False):
            return False
        self.lock = lock
        logger.info("Acquired the RedBeat lock")
        return True

    def tick(self, **kwargs: Any) -> float:
        try:
            if self.lock is None and not self._claim():
                return 1.0
            if not self._installed:
                self.lock.extend(int(self.lock_timeout))
                self.setup_schedule()
                self._installed = True
            return super().tick(**kwargs)
        except redis_errors.LockNotOwnedError:
            self.lock = None
            self._installed = False
            logger.warning("Lost the RedBeat lock, waiting for the scheduler election")
        except redis_errors.RedisError as error:
            if not _promotion_error(error):
                raise
            logger.warning(
                "Waiting for the Redis primary before scheduling tasks", extra={"error_type": type(error).__name__}
            )
        return 1.0

    def maybe_due(self, entry: RedBeatSchedulerEntry, **kwargs: Any) -> float | None:
        # A stalled tick can outlive its lease while publishing the preceding task.
        if self.lock is None or not self.lock.owned():
            raise redis_errors.LockNotOwnedError("Lost the RedBeat lock before dispatch")
        return super().maybe_due(entry, **kwargs)

    def close(self) -> None:
        try:
            super().close()
        except redis_errors.LockNotOwnedError:
            self.lock = None
        except redis_errors.RedisError as error:
            if not _promotion_error(error):
                raise
            logger.warning("Redis unavailable at shutdown, the RedBeat lock will expire")

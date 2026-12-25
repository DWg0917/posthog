from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

from unittest.mock import patch

from django.conf import settings
from django.test import SimpleTestCase

from celery import Celery
from celery.schedules import schedule
from redbeat.schedulers import RedBeatSchedulerEntry, acquire_distributed_beat_lock, get_redis
from redis import exceptions as redis_errors

from posthog.redis_scheduler import SelfManagedScheduler


class SelfManagedSchedulerTest(SimpleTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.prefix = f"test:beat:{uuid4().hex}:"
        self.app = Celery("test_beat", broker="memory://", set_as_current=False, fixups=[])
        self.addCleanup(self.app.close)
        self.app.conf.update(
            redbeat_redis_url=settings.REDIS_URL,
            redbeat_key_prefix=self.prefix,
            redbeat_lock_timeout=30,
            result_expires=None,
        )
        self.redis = get_redis(self.app)
        self.assertEqual(self.app.redbeat_conf.key_prefix, self.prefix)
        self.addCleanup(self._clean_keys)

    def _clean_keys(self) -> None:
        for key in self.redis.scan_iter(match=f"{self.prefix}*"):
            self.redis.delete(key)

    def _scheduler(self) -> SelfManagedScheduler:
        scheduler = SelfManagedScheduler(self.app, max_interval=5)
        self.addCleanup(scheduler.close)
        return scheduler

    def _due_task(self) -> RedBeatSchedulerEntry:
        entry = RedBeatSchedulerEntry(
            name="hourly-report",
            task="test.send_hourly_report",
            schedule=schedule(timedelta(hours=1), app=self.app),
            app=self.app,
            last_run_at=self.app.now() - timedelta(hours=2),
        )
        entry.save()
        return entry

    def test_only_the_current_owner_dispatches_after_promotion(self) -> None:
        first, second = self._scheduler(), self._scheduler()
        acquire_distributed_beat_lock(sender=SimpleNamespace(scheduler=first))
        first.tick()
        self.assertEqual(second.tick(), 1.0)
        self.assertIsNone(second.lock)
        entry = self._due_task()
        self.redis.delete(first.lock_key)
        with patch.object(self.app, "send_task") as publish:
            second.tick()
            self.assertTrue(second.lock.owned())
            self.assertEqual(first.tick(), 1.0)
            self.assertIsNone(first.lock)
            first.close()
            self.assertTrue(second.lock.owned())
            second.tick()
            second.close()
            first.tick()
            self.assertTrue(first.lock.owned())
            publish.assert_called_once()
            self.assertEqual(publish.call_args.args[0], entry.task)
        self.assertEqual(RedBeatSchedulerEntry.from_key(entry.key, app=self.app).total_run_count, 1)
        self.assertLessEqual(self.redis.ttl(first.lock_key), 30)

    def test_unavailable_primary_prevents_setup_and_dispatch_until_recovery(self) -> None:
        scheduler = self._scheduler()
        self._due_task()
        with patch.object(self.app, "send_task") as publish:
            for error in (
                redis_errors.ResponseError("NOREPLICAS Not enough good replicas to write"),
                redis_errors.ConnectionError("lost connection"),
                redis_errors.TimeoutError(),
                redis_errors.ReadOnlyError(),
                redis_errors.MasterDownError("MASTERDOWN Link with primary is down"),
            ):
                with self.subTest(error=error), patch.object(self.redis, "lock", side_effect=error):
                    self.assertEqual(scheduler.tick(), 1.0)
                    self.assertIsNone(scheduler.lock)
                    publish.assert_not_called()
            scheduler.tick()
            publish.assert_called_once()

    def test_loss_during_a_tick_prevents_dispatch_of_a_stale_entry(self) -> None:
        scheduler = self._scheduler()
        scheduler.tick()
        entry = self._due_task()
        self.redis.set(scheduler.lock_key, "replacement", ex=30)
        with patch.object(self.app, "send_task") as publish:
            with self.assertRaises(redis_errors.LockNotOwnedError):
                scheduler.maybe_due(entry)
            self.assertEqual(scheduler.tick(), 1.0)
            self.assertEqual(scheduler.tick(), 1.0)
            publish.assert_not_called()
        self.assertEqual(self.redis.get(scheduler.lock_key), "replacement")

    def test_transient_renewal_error_keeps_the_lease_but_skips_dispatch(self) -> None:
        scheduler = self._scheduler()
        scheduler.tick()
        self._due_task()
        with patch.object(self.app, "send_task") as publish:
            with patch.object(scheduler.lock, "extend", side_effect=redis_errors.ConnectionError()):
                self.assertEqual(scheduler.tick(), 1.0)
                publish.assert_not_called()
            scheduler.tick()
            publish.assert_called_once()

    def test_credentials_and_unexpected_redis_errors_are_fatal(self) -> None:
        scheduler = self._scheduler()
        for error in (
            redis_errors.AuthenticationError(),
            redis_errors.AuthorizationError(),
            redis_errors.ResponseError("WRONGTYPE"),
        ):
            with (
                self.subTest(error=error),
                patch.object(self.redis, "lock", side_effect=error),
                self.assertRaises(type(error)),
            ):
                scheduler.tick()

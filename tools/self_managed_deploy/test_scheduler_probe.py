import json
from uuid import uuid4

import unittest
from unittest.mock import Mock

from tools.self_managed_deploy.scheduler_probe import probe_scheduler, verify_delivery


class SchedulerProbeTest(unittest.TestCase):
    def test_matches_the_message_identity_lease_and_reservation_count(self) -> None:
        marker = uuid4()

        def delivery(task="celery.accumulate", value=str(marker), queue="lab-beat-" + marker.hex):
            return json.dumps(
                {
                    "headers": {"id": value, "task": task},
                    "properties": {"delivery_info": {"routing_key": queue}},
                }
            )

        message = delivery()
        verify_delivery(marker, 1, [message], 45000)
        for reservations, queue, ttl in (
            (0, [message], 15000),
            (2, [message], 15000),
            (1, [], 15000),
            (1, [message, message], 15000),
            (1, [message], -1),
            (1, [message], 45001),
            (1, [delivery(value=str(uuid4()))], 15000),
            (1, [delivery(task="another")], 15000),
            (1, [delivery(queue="celery")], 15000),
        ):
            with self.subTest(reservations=reservations, queue=queue, ttl=ttl), self.assertRaises(RuntimeError):
                verify_delivery(marker, reservations, queue, ttl)

    def test_create_and_read_through_different_app_routers(self) -> None:
        app = Mock()
        marker = uuid4()
        for action, service in (("seed", "celery-beat"), ("check", "second-celery-beat"), ("clear", "celery-beat")):
            with self.subTest(action=action):
                probe_scheduler(app, action, marker)
                self.assertEqual(
                    app.compose.call_args.args, ("exec", "-T", service, "python", "-IB", "-", action, str(marker))
                )

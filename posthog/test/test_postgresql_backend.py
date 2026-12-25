from unittest import (
    TestCase as UnitTestCase,
    mock,
)

from django.db import connections
from django.test import TestCase, override_settings

from posthog.db_backends.postgresql.base import CONNECTION_OPEN_METRIC, DatabaseWrapper


class TestPostgresqlBackend(TestCase):
    def test_opening_a_connection_records_how_long_it_took(self) -> None:
        connection = connections.create_connection("default")
        self.addCleanup(connection.close)

        with mock.patch("posthog.db_backends.postgresql.base.posthoganalytics") as analytics:
            connection.connect()

        analytics.default_client.metrics.histogram.assert_called_once_with(
            CONNECTION_OPEN_METRIC, mock.ANY, unit="us", attributes={"alias": "default"}
        )


class TestRouterConnection(UnitTestCase):
    @override_settings(SELF_MANAGED_LOCAL_FEATURES=True)
    def test_only_disconnected_router_handshakes_are_retried(self) -> None:
        for host, reason, reconnect in (
            ("postgres-router", "server closed the connection unexpectedly", True),
            ("second-postgres-router", "Connection reset by peer", True),
            ("postgres-router", "password authentication failed", False),
            ("db", "server closed the connection unexpectedly", False),
        ):
            db = DatabaseWrapper({"OPTIONS": {}})
            failure = db.Database.OperationalError(reason)
            opened = mock.Mock()
            with (
                self.subTest(host=host, reason=reason),
                mock.patch.object(db.Database, "connect", side_effect=[failure, opened]),
                mock.patch("posthog.db_backends.postgresql.base.time.sleep"),
            ):
                if reconnect:
                    self.assertIs(db.get_new_connection({"host": host}), opened)
                else:
                    with self.assertRaises(db.Database.OperationalError):
                        db.get_new_connection({"host": host})

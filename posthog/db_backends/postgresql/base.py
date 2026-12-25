import time
from typing import Any

from django.conf import settings
from django.db.backends.postgresql.base import DatabaseWrapper as PostgresDatabaseWrapper

import psycopg
import posthoganalytics

CONNECTION_OPEN_METRIC = "postgres.connection.open.duration"
MICROSECONDS_PER_SECOND = 1_000_000


class DatabaseWrapper(PostgresDatabaseWrapper):
    def get_new_connection(self, conn_params: dict[str, Any]) -> psycopg.Connection[Any]:
        try:
            return super().get_new_connection(conn_params)
        except psycopg.OperationalError as exc:
            if (
                not settings.SELF_MANAGED_LOCAL_FEATURES
                or conn_params.get("host") not in {"postgres-router", "second-postgres-router"}
                or exc.sqlstate is not None
                or not any(
                    reason in str(exc)
                    for reason in ("server closed the connection unexpectedly", "Connection reset by peer")
                )
            ):
                raise
            time.sleep(0.25)
            return super().get_new_connection(conn_params)

    def connect(self) -> None:
        started_at = time.perf_counter()
        super().connect()
        client = posthoganalytics.default_client
        if client is None:
            return
        client.metrics.histogram(
            CONNECTION_OPEN_METRIC,
            (time.perf_counter() - started_at) * MICROSECONDS_PER_SECOND,
            unit="us",
            attributes={"alias": self.alias},
        )

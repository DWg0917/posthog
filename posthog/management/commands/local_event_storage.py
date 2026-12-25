import json

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from posthog.clickhouse.client import sync_execute
from posthog.clickhouse.query_tagging import Feature, Product, tags_context
from posthog.clickhouse.self_managed_events import NATIVE_EVENT_OBJECTS, verify_event_objects
from posthog.clickhouse.workload import Workload

TABLES = (
    "events_json_mv",
    *NATIVE_EVENT_OBJECTS,
    "events_recent_json_mv",
    "events_json_recent_mv",
    "sharded_events",
    "sharded_events_recent",
    "sharded_events_json_recent",
    "events",
    "events_recent",
    "events_json_recent",
    "distributed_events_recent",
)

STORAGE = """
SELECT hostName() AS replica_host, name, engine, total_rows, total_bytes,
       extract(engine_full, '(?i) TTL (.*?)(?: SETTINGS |$)') AS table_ttl
FROM clusterAllReplicas(%(cluster)s, system, tables)
WHERE database = %(database)s AND name IN %(tables)s
ORDER BY replica_host, name
"""

READS = """
SELECT table_name, uniqExact(initial_query_id), max(event_time)
FROM clusterAllReplicas(%(cluster)s, system, query_log)
ARRAY JOIN tables AS table_name
WHERE event_date >= today() - %(days)s AND event_time >= now() - toIntervalDay(%(days)s)
    AND type = 'QueryFinish' AND query_kind = 'Select' AND table_name IN %(qualified)s
GROUP BY table_name
ORDER BY table_name
"""


class Command(BaseCommand):
    help = "Inspect event table sizes on every replica and optionally summarize logged reads."

    def add_arguments(self, parser):
        parser.add_argument("--verify-writes", action="store_true")
        parser.add_argument("--read-days", type=int, default=0, choices=range(0, 32))

    def handle(self, *args, **options):
        if not settings.SELF_MANAGED_LOCAL_FEATURES or settings.EE_AVAILABLE or settings.CLOUD_DEPLOYMENT:
            raise CommandError("This command requires a self-managed installation with local access.")
        database = settings.CLICKHOUSE_DATABASE
        days = options["read_days"]
        with tags_context(product=Product.PRODUCT_ANALYTICS, feature=Feature.DEBUG_QUERY):
            storage = sync_execute(
                STORAGE,
                {"cluster": settings.CLICKHOUSE_CLUSTER, "database": database, "tables": TABLES},
                workload=Workload.OFFLINE,
                readonly=True,
                settings={"skip_unavailable_shards": 0, "max_execution_time": 60},
            )
            if not storage:
                raise CommandError("No event tables found. Check the database and cluster configuration.")
            if options["verify_writes"]:
                try:
                    verify_event_objects(
                        ((row[0], row[1], row[2]) for row in storage),
                        single=settings.SELF_MANAGED_EVENTS_SINGLE_WRITE,
                    )
                except ValueError as error:
                    raise CommandError(str(error)) from error
            reads = {}
            if days:
                rows = sync_execute(
                    READS,
                    {
                        "cluster": settings.CLICKHOUSE_CLUSTER,
                        "days": days,
                        "qualified": tuple(f"{database}.{table}" for table in TABLES),
                    },
                    workload=Workload.OFFLINE,
                    readonly=True,
                    settings={"skip_unavailable_shards": 0, "max_execution_time": 60, "max_threads": 2},
                )
                reads = {table: {"queries": count, "last_read": last.isoformat()} for table, count, last in rows}
        self.stdout.write(
            json.dumps(
                {
                    "database": database,
                    "read_days": days,
                    "observed_reads": reads if days else None,
                    "replicas": [
                        {
                            "host": host,
                            "table": table,
                            "engine": engine,
                            "rows": count,
                            "bytes": size,
                            "table_ttl": ttl or None,
                        }
                        for host, table, engine, count, size, ttl in storage
                    ],
                },
                sort_keys=True,
            )
        )

from collections.abc import Iterable, Iterator
from contextlib import ExitStack, contextmanager
from importlib import import_module

from django.conf import settings

NATIVE_EVENT_OBJECTS = (
    "sharded_events_json",
    "writable_events_json",
    "events_json",
    "kafka_events_json_native_json",
    "events_json_table_mv",
)


def single_write_enabled() -> bool:
    return settings.SELF_MANAGED_EVENTS_SINGLE_WRITE and not settings.EE_AVAILABLE and not settings.CLOUD_DEPLOYMENT


@contextmanager
def event_migration_plan() -> Iterator[None]:
    excluded = []
    if single_write_enabled():
        excluded.append("0289_events_json_schema")
    if settings.SELF_MANAGED_CLICKHOUSE_CLUSTER and not settings.EE_AVAILABLE and not settings.CLOUD_DEPLOYMENT:
        # In this topology the MSK and WarpStream aliases point at the same brokers.
        excluded.append("0227_warpstream_kafka_engines")

    # Planning and infi's executor both load operations from the cached migration module.
    with ExitStack() as restore:
        for name in excluded:
            migration = import_module(f"posthog.clickhouse.migrations.{name}")
            restore.callback(setattr, migration, "operations", migration.operations)
            migration.operations = []
        yield


def verify_event_objects(objects: Iterable[tuple[str, str, str]], *, single: bool) -> None:
    by_host: dict[str, dict[str, str]] = {}
    for host, name, engine in objects:
        by_host.setdefault(host, {})[name] = engine
    if not by_host:
        raise ValueError("No event objects found.")
    for host, tables in by_host.items():
        if "sharded_events" not in tables or tables.get("events_json_mv") != "MaterializedView":
            raise ValueError(f"Missing primary event pipeline on {host}.")
        present = set(NATIVE_EVENT_OBJECTS).intersection(tables)
        if single and present:
            raise ValueError(f"Single-write mode found existing native JSON objects on {host}: {sorted(present)}")
        if not single and (
            len(present) != len(NATIVE_EVENT_OBJECTS) or tables.get("events_json_table_mv") != "MaterializedView"
        ):
            raise ValueError(f"Incomplete native JSON pipeline on {host}.")

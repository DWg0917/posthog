import ast
import sys
import runpy
from pathlib import Path
from types import SimpleNamespace

import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


class EventWriteModeTest(unittest.TestCase):
    def load(self, path, *, single=True, cluster=False, enterprise=False, cloud=None):
        settings = SimpleNamespace(
            SELF_MANAGED_EVENTS_SINGLE_WRITE=single,
            SELF_MANAGED_CLICKHOUSE_CLUSTER=cluster,
            EE_AVAILABLE=enterprise,
            CLOUD_DEPLOYMENT=cloud,
            TEST=False,
        )
        modules = {
            "django.conf": SimpleNamespace(settings=settings),
            "posthoganalytics": SimpleNamespace(),
            "posthog.cloud_utils": SimpleNamespace(is_cloud=lambda: bool(cloud)),
            "posthog.models.instance_setting": SimpleNamespace(get_instance_setting=lambda key: True),
            "posthog.utils": SimpleNamespace(get_instance_region=lambda: None),
        }
        with patch.dict(sys.modules, modules):
            return runpy.run_path(str(ROOT / path))

    def test_schema_sync_omits_only_the_five_native_objects(self):
        schema = ROOT / "posthog/clickhouse/schema.py"
        modules = {}
        for node in ast.parse(schema.read_text()).body:
            if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith(("posthog.", "products.")):
                module = modules.setdefault(node.module, SimpleNamespace())
                for alias in node.names:
                    setattr(module, alias.name, [] if alias.name == "EMBEDDING_TABLES" else alias.name)

        def queries(single, sharded=False):
            modules["posthog.clickhouse.self_managed_signals"].sharded_signals_enabled = lambda: sharded
            helper = self.load("posthog/clickhouse/self_managed_events.py", single=single)
            modules["posthog.clickhouse.self_managed_events"] = SimpleNamespace(**helper)
            with patch.dict(sys.modules, modules):
                return runpy.run_path(str(schema))["CREATE_TABLE_QUERIES"]

        sharded_queries = queries(True, sharded=True)
        self.assertNotIn("LOGS_DISTRIBUTED2_TABLE_SQL", sharded_queries)
        self.assertTrue(
            {"LOGS34_DISTRIBUTED_TABLE_SQL", "WRITABLE_LOGS34_TABLE_SQL", "writable_trace_spans_sql"}
            <= set(sharded_queries)
        )
        dual = queries(False)
        single = queries(True)
        omitted = {
            "EVENTS_JSON_TABLE_SQL",
            "WRITABLE_EVENTS_JSON_TABLE_SQL",
            "DISTRIBUTED_EVENTS_JSON_TABLE_SQL",
            "KAFKA_EVENTS_NATIVE_JSON_TABLE_SQL",
            "EVENTS_JSON_TABLE_MV_SQL",
        }
        self.assertEqual(set(dual) - set(single), omitted)
        self.assertEqual(single, tuple(query for query in dual if query not in omitted))
        self.assertTrue(
            {
                "EVENTS_TABLE_SQL",
                "EVENTS_TABLE_JSON_MV_SQL",
                "KAFKA_EVENTS_TABLE_JSON_SQL",
                "EVENTS_JSON_RECENT_MV_SQL",
                "SHARDED_EVENTS_RECENT_MV_SQL",
            }
            <= set(single)
        )

    def test_migration_plan_restores_each_exclusion_even_after_interruption(self):
        for config, native, warpstream in [
            ({}, False, True),
            ({"single": False}, True, True),
            ({"cluster": True}, False, False),
            ({"cluster": True, "single": False}, True, False),
            ({"cluster": True, "enterprise": True}, True, True),
            ({"cluster": True, "cloud": "EU"}, True, True),
        ]:
            plan = self.load("posthog/clickhouse/self_managed_events.py", **config)["event_migration_plan"]
            events, engines = [object()], [object()]
            schema = SimpleNamespace(operations=events)
            kafka = SimpleNamespace(operations=engines)
            modules = {
                "posthog.clickhouse.migrations.0289_events_json_schema": schema,
                "posthog.clickhouse.migrations.0227_warpstream_kafka_engines": kafka,
            }
            with self.subTest(config=config), patch.dict(sys.modules, modules):
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    with plan():
                        self.assertEqual(schema.operations, events if native else [])
                        self.assertEqual(kafka.operations, engines if warpstream else [])
                        raise RuntimeError("interrupted")
                self.assertIs(schema.operations, events)
                self.assertIs(kafka.operations, engines)

    def test_verification_rejects_any_native_object_left_on_one_replica(self):
        module = self.load("posthog/clickhouse/self_managed_events.py")
        verify = module["verify_event_objects"]
        primary = [
            (host, name, engine)
            for host in ("a", "b")
            for name, engine in (
                ("sharded_events", "ReplicatedReplacingMergeTree"),
                ("events_json_mv", "MaterializedView"),
                ("events_json_recent_mv", "MaterializedView"),
                ("events_recent_json_mv", "MaterializedView"),
            )
        ]
        verify(primary, single=True)
        for name in module["NATIVE_EVENT_OBJECTS"]:
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                verify([*primary, ("b", name, "MaterializedView")], single=True)
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            verify(primary, single=False)
        with self.assertRaisesRegex(ValueError, "primary"):
            verify(primary[1:], single=True)

    def test_explicit_opt_ins_cannot_read_a_stale_table(self):
        for single in (True, False):
            with self.subTest(single=single):
                routes = self.load("posthog/models/event/new_events_schema.py", single=single)
                exports = self.load("products/batch_exports/backend/events_table.py", single=single)
                self.assertEqual(routes["project_moved_to_new_events_table"](1), not single)
                with routes["new_events_schema_for_request"](True):
                    self.assertEqual(routes["use_new_events_schema"](1), not single)
                    self.assertEqual(
                        routes["use_new_events_schema"](1, SimpleNamespace(useNewEventsSchema=True)), not single
                    )
                self.assertEqual(exports["batch_exports_read_new_events_table"](1, export_opted_in=True), not single)

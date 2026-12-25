import json
import tempfile
from pathlib import Path

import unittest

from tools.self_managed_deploy.shared_kafka import (
    ASSIGNED,
    BROKERS,
    DETACHED,
    EXTRA,
    OBJECTS,
    PRIMARY,
    ROUTES,
    plan,
    retire,
)


class SharedKafkaTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.backup = Path(temp.name) / "before.json"
        self.active = {}
        self.detached = {}
        self.assigned = []
        self.brokers = "10.0.1.2:9092,10.0.1.3:9092,10.0.1.4:9092"
        for base, target, topic, group, duplicate in ROUTES:
            self.assigned.append({"table": "kafka_" + base, "topics": [topic]})
            for source, collection, consumer in (
                (base, "msk_cluster", group),
                (target + "_ws", "warpstream_ingestion", duplicate),
            ):
                table = "kafka_" + source
                view = source + "_mv"
                self.active[table] = {
                    "name": table,
                    "uuid": table + "-id",
                    "engine": "Kafka",
                    "create_table_query": f"CREATE TABLE posthog.{table}",
                    "engine_full": f"Kafka({collection}, kafka_topic_list = '{topic}', kafka_group_name = '{consumer}', kafka_format = 'JSONEachRow')",
                    "dependencies_database": ["posthog"],
                    "dependencies_table": [view],
                    "schema_rows": [[1, "value", "String"]],
                }
                self.active[view] = {
                    "name": view,
                    "uuid": view + "-id",
                    "engine": "MaterializedView",
                    "create_table_query": f"CREATE MATERIALIZED VIEW posthog.{view} TO posthog.writable_{target} AS SELECT value FROM posthog.{table}",
                    "as_select": f"SELECT value FROM posthog.{table}",
                    "dependencies_table": [],
                }

    def execute(self, *args):
        sql = args[-1]
        if sql == BROKERS:
            return self.brokers
        for query, rows in (
            (OBJECTS, self.active.values()),
            (DETACHED, self.detached.values()),
            (ASSIGNED, self.assigned),
        ):
            if sql == query:
                return "\n".join(json.dumps(r) for r in rows)
        self.assertTrue(self.backup.is_file())
        name = sql.split()[2].removeprefix("posthog.")
        self.assertIn(name, EXTRA)
        self.assertEqual(sql, f"DETACH TABLE posthog.{name} PERMANENTLY SYNC")
        row = self.active.pop(name)
        self.assertFalse(row["dependencies_table"])
        self.detached[name] = {"table": name, "uuid": row["uuid"], "is_permanently": 1}
        for obj in self.active.values():
            if obj["dependencies_table"] == [name]:
                obj.update(dependencies_table=[], dependencies_database=[])
        return ""

    def test_plan_never_writes_and_retirement_keeps_the_originals_and_private_metadata(self):
        self.assertEqual(plan(self.execute)[1], EXTRA)
        self.assertFalse(self.detached)
        self.assertEqual(retire(self.execute, self.backup), 6)
        self.assertEqual(set(self.active), set(PRIMARY))
        self.assertEqual(set(self.detached), set(EXTRA))
        self.assertEqual(self.backup.stat().st_mode & 0o777, 0o600)
        saved = json.loads(self.backup.read_text())
        self.assertEqual(set(saved), set(EXTRA))
        self.assertEqual(saved["kafka_tophog_ws"]["uuid"], "kafka_tophog_ws-id")
        self.assertEqual(retire(self.execute, self.backup), 0)
        self.assertEqual(json.loads(self.backup.read_text()), saved)

    def test_never_overwrites_a_previous_backup(self):
        self.backup.write_text("original")
        with self.assertRaises(FileExistsError):
            retire(self.execute, self.backup)
        self.assertFalse(self.detached)
        self.assertEqual(self.backup.read_text(), "original")

    def test_refuses_partial_or_inactive_routes(self):
        self.assigned[1]["topics"] = []
        with self.assertRaisesRegex(ValueError, "primary consumer"):
            retire(self.execute, self.backup)
        del self.active["kafka_log_entries_ws"]
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            retire(self.execute, self.backup)
        self.assertFalse(self.backup.exists())

    def test_refuses_incompatible_sources_destinations_and_projections(self):
        for obj, change in [
            ("kafka_app_metrics2", {"dependencies_table": ["app_metrics2_mv", "another"]}),
            ("kafka_log_entries_ws", {"schema_rows": [[1, "value", "UInt64"]]}),
            ("kafka_tophog_ws", {"engine_full": self.active["kafka_tophog_ws"]["engine_full"] + " SETTINGS changed=1"}),
            (
                "tophog_ws_mv",
                {
                    "create_table_query": "CREATE MATERIALIZED VIEW posthog.tophog_ws_mv TO posthog.another AS SELECT value"
                },
            ),
            ("app_metrics2_ws_mv", {"as_select": "SELECT value FROM posthog.kafka_app_metrics2_ws WHERE value != ''"}),
            ("log_entries_ws_mv", {"dependencies_table": ["downstream"]}),
        ]:
            original = self.active[obj]
            self.active[obj] = {**original, **change}
            with self.subTest(obj=obj, change=change), self.assertRaises(ValueError):
                retire(self.execute, self.backup)
            self.active[obj] = original
            self.assertFalse(self.detached)
            self.assertFalse(self.backup.exists())

    def test_broker_mismatch_blocks_changes(self):
        self.brokers = "[HIDDEN]"
        with self.assertRaisesRegex(ValueError, "private Kafka"):
            retire(self.execute, self.backup)
        self.assertFalse(self.backup.exists())

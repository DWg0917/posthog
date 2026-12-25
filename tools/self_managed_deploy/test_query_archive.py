import json
from uuid import uuid4

import unittest

from tools.self_managed_deploy.query_archive import (
    BUFFER,
    COLUMNS,
    CREATE,
    DATA,
    LEGACY_ENGINE,
    METADATA,
    READER,
    ROUTED_ENGINE,
    STANDBY,
    SWAP,
    VIEW,
    WRITER,
    switch_writer,
)


class ArchiveSwitchTest(unittest.TestCase):
    def setUp(self):
        self.commands = []
        self.tables = {
            WRITER: {"engine": "Distributed", "route": LEGACY_ENGINE},
            VIEW: {"engine": "MaterializedView", "target_database": "posthog", "target_table": WRITER},
            DATA: {"engine": "ReplicatedAggregatingMergeTree"},
            BUFFER: {
                "engine": "Buffer",
                "route": f"Buffer('posthog','{DATA}',1,10,60,10000,1000000,10000000,100000000)",
            },
            READER: {"engine": "Distributed", "route": f"Distributed('ops','posthog','{DATA}')"},
        }
        for row in self.tables.values():
            row.update(
                id=str(uuid4()),
                queues=[],
                dependencies_table=[],
                atomic_db="1",
                hosts=6,
                servers=6,
                matched=6,
                healthy=1,
            )
        self.column_types = {}

    def query(self, sql):
        if sql == METADATA:
            return "\n".join(json.dumps(dict(row, name=name)) for name, row in self.tables.items())
        if sql == COLUMNS:
            return "\n".join(
                json.dumps({"table": name, "name": "initial_query_id", "type": self.column_types.get(name, "String")})
                for name in (WRITER, BUFFER, STANDBY)
                if name in self.tables
            )
        self.commands.append(sql)
        if sql == CREATE:
            self.tables[STANDBY] = dict(self.tables[WRITER], id=str(uuid4()), route=ROUTED_ENGINE)
        elif sql == SWAP:
            self.tables[WRITER], self.tables[STANDBY] = self.tables[STANDBY], self.tables[WRITER]
        else:
            self.fail("Unexpected DDL")
        return ""

    def test_preview_then_switch_once_and_restore_the_same_writer(self):
        old = self.tables[WRITER]["id"]
        self.assertEqual(switch_writer(self.query), "would_switch")
        self.assertFalse(self.commands)
        self.assertEqual(switch_writer(self.query, apply=True), "switched")
        self.assertEqual(self.tables[STANDBY]["id"], old)
        self.assertEqual(switch_writer(self.query, apply=True), "unchanged")
        self.assertEqual(switch_writer(self.query, rollback=True), "restored")
        self.assertEqual(self.tables[WRITER]["id"], old)
        self.assertEqual(switch_writer(self.query, rollback=True), "unchanged")
        self.assertEqual(switch_writer(self.query, apply=True), "switched")
        self.assertEqual(self.commands, [CREATE, SWAP, SWAP, SWAP])

    def test_fresh_layout_has_no_previous_writer(self):
        self.tables[WRITER]["route"] = ROUTED_ENGINE
        self.assertEqual(switch_writer(self.query, apply=True), "unchanged")
        with self.assertRaisesRegex(ValueError, "previous writer"):
            switch_writer(self.query, rollback=True)
        self.assertFalse(self.commands)

    def test_refuses_partial_or_unexpected_routes_and_pending_writes(self):
        for name, field, value in (
            (WRITER, "queues", [WRITER]),
            (WRITER, "hosts", "5"),
            (WRITER, "servers", 9),
            (WRITER, "healthy", 0),
            (WRITER, "atomic_db", 0),
            (WRITER, "matched", 3),
            (WRITER, "route", "Distributed('other','posthog','buffer')"),
            (WRITER, "dependencies_table", ["new_view"]),
            (VIEW, "target_database", "other"),
            (VIEW, "target_table", "unrelated"),
            (READER, "route", "unrelated"),
            (DATA, "engine", "MergeTree"),
            (BUFFER, "route", "other"),
        ):
            original = self.tables[name]
            with self.subTest(name=name, field=field), self.assertRaises(ValueError):
                self.tables[name] = {**original, field: value}
                switch_writer(self.query, apply=True)
            self.tables[name] = original
        self.assertFalse(self.commands)

    def test_mismatched_columns_block_the_exchange(self):
        self.column_types[STANDBY] = "UInt64"
        with self.assertRaisesRegex(ValueError, "columns"):
            switch_writer(self.query, apply=True)
        self.assertEqual(self.commands, [CREATE])
        self.column_types.clear()
        self.assertEqual(switch_writer(self.query, apply=True), "switched")
        self.assertEqual(self.commands, [CREATE, SWAP])

    def _change_table(self, sql, *, change_at):
        result = self.query(sql)
        if sql == change_at:
            self.tables[DATA]["id"] = str(uuid4())
        return result

    def test_rechecks_table_ids_before_switching(self):
        with self.assertRaisesRegex(ValueError, "metadata changed"):
            switch_writer(lambda sql: self._change_table(sql, change_at=CREATE), apply=True)
        self.assertEqual(self.commands, [CREATE])
        self.assertEqual(self.tables[WRITER]["route"], LEGACY_ENGINE)

    def test_rechecks_ids_after_exchange(self):
        with self.assertRaisesRegex(ValueError, "table IDs"):
            switch_writer(lambda sql: self._change_table(sql, change_at=SWAP), apply=True)
        self.assertEqual(self.commands, [CREATE, SWAP])

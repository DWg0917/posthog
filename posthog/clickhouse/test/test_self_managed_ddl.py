import unittest
from unittest.mock import Mock, patch

from django.test import SimpleTestCase, override_settings

from posthog.clickhouse.client import migration_tools
from posthog.clickhouse.cluster import ClickhouseCluster, ConnectionInfo, HostInfo, Query
from posthog.clickhouse.logs import (
    KAFKA_LOGS34_AVRO_MV,
    LOGS34_DISTRIBUTED_TABLE_SQL,
    LOGS34_TABLE_SQL,
    WRITABLE_LOGS34_TABLE_SQL,
)
from posthog.clickhouse.query_log_archive import (
    SHARDED_QUERY_LOG_ARCHIVE_V3_TABLE_SQL,
    WRITABLE_QUERY_LOG_ARCHIVE_V3_TABLE_SQL,
)
from posthog.clickhouse.self_managed_signals import SHARD_KEY, verify_signal_objects, writable_trace_spans_sql
from posthog.clickhouse.traces import (
    KAFKA_TRACE_SPANS_AVRO_MV,
    TRACE_SPANS_DISTRIBUTED_TABLE_SQL,
    TRACE_SPANS_TABLE_SQL,
)


class SelfManagedDDLTest(unittest.TestCase):
    def setUp(self):
        self.cluster = Mock(spec=ClickhouseCluster)
        self.cluster.num_shards = 2
        self.enterContext(patch.object(migration_tools, "get_migrations_cluster", return_value=self.cluster))
        self.enterContext(
            patch.multiple(
                migration_tools.settings,
                SELF_MANAGED_CLICKHOUSE_CLUSTER=True,
                EE_AVAILABLE=False,
                CLICKHOUSE_CLUSTER="analytics",
                CLICKHOUSE_DATABASE="data",
                CLICKHOUSE_WRITABLE_CLUSTER="ingest",
                CLICKHOUSE_AUX_CLUSTER="batch",
                CLICKHOUSE_SINGLE_SHARD_CLUSTER="shared",
            )
        )

    def set_paths(self, *paths: str | None):
        results = {}
        for i, path in enumerate(paths):
            host = HostInfo(ConnectionInfo(f"db-{i}", 9000), i // 3 + 1, i % 3 + 1, None, None)
            results[host] = [(path,)] if path else []
        self.cluster.map_all_hosts.return_value.result.return_value = results

    def execute(self, statement: str):
        operation = migration_tools.run_sql_with_exceptions(statement)
        operation._func(None)

    def test_on_cluster_is_submitted_once(self):
        statement = "ALTER TABLE events ON CLUSTER migrations ADD COLUMN new_column UInt8"
        self.execute(statement)
        self.cluster.any_host.assert_called_once_with(Query(statement))
        self.cluster.map_all_hosts.assert_not_called()
        self.cluster.map_one_host_per_shard.assert_not_called()

    def test_alter_replicated_per_shard_and_wait_for_all_copies(self):
        self.set_paths("a", "a", "a", "b", "b", "b")
        statement = "ALTER TABLE IF EXISTS `archive`.`sharded_hits` ADD COLUMN visitor String"
        self.execute(statement)
        check = self.cluster.map_all_hosts.call_args.args[0]
        self.assertEqual(check.parameters, {"database": "archive", "table": "sharded_hits"})
        self.cluster.map_one_host_per_shard.assert_called_once_with(Query(statement, settings={"alter_sync": "2"}))
        self.cluster.any_host.assert_not_called()

    def test_alter_shared_table_once_across_shards(self):
        self.set_paths(*(["one"] * 6))
        statement = "ALTER TABLE counts ADD COLUMN n UInt64"
        self.execute(statement)
        self.cluster.any_host.assert_called_once_with(Query(statement, settings={"alter_sync": "2"}))
        self.cluster.map_one_host_per_shard.assert_not_called()

    def test_alter_nonreplicated_table_per_host(self):
        self.set_paths(*([None] * 6))
        statement = "ALTER TABLE local_view MODIFY COLUMN n UInt64"
        self.execute(statement)
        self.assertEqual(self.cluster.map_all_hosts.call_count, 2)
        self.assertEqual(self.cluster.map_all_hosts.call_args.args[0], Query(statement))

    def test_aborts_before_ddl_on_incomplete_or_inconsistent_replicas(self):
        for paths in (("a", "a", None, "b", "b", "b"), ("a", "b", "a", "a", "b", "b"), ("a", "b", "c", "d", "e", "f")):
            with self.subTest(paths=paths):
                self.cluster.reset_mock()
                self.set_paths(*paths)
                with self.assertRaises(RuntimeError):
                    self.execute("ALTER TABLE sharded_hits ADD COLUMN visitor String")
                self.cluster.map_one_host_per_shard.assert_not_called()
                self.cluster.any_host.assert_not_called()
                self.assertEqual(self.cluster.map_all_hosts.call_count, 1)

    def test_write_route_only_overrides_destination_in_distributed_engine(self):
        statement = (
            "CREATE TABLE IF NOT EXISTS data.writable_hits (analytics String) "
            "ENGINE = Distributed('analytics', 'data', 'sharded_hits', cityHash64(analytics))"
        )
        self.execute(statement)
        self.cluster.map_all_hosts.assert_called_once_with(Query(statement.replace("'analytics'", "'ingest'")))
        read = statement.replace("writable_hits", "hits")
        self.execute(read)
        self.assertEqual(self.cluster.map_all_hosts.call_args.args[0], Query(read))

    def test_shared_auxiliary_table_reads_one_copy(self):
        statement = "CREATE TABLE `data`.`logs` AS data.log_entries ENGINE=Distributed(batch, data, log_entries)"
        self.set_paths(*(["same"] * 6))
        self.execute(statement)
        self.assertEqual(self.cluster.map_all_hosts.call_args.args[0], Query(statement.replace("(batch,", "(shared,")))
        self.set_paths("a", "a", "a", "b", "b", "b")
        self.execute(statement)
        self.assertEqual(self.cluster.map_all_hosts.call_args.args[0], Query(statement))

    def test_rejects_invalid_write_cluster_names(self):
        with patch.object(migration_tools.settings, "CLICKHOUSE_WRITABLE_CLUSTER", "invalid-name"):
            with self.assertRaisesRegex(ValueError, "Invalid ClickHouse cluster name"):
                self.execute("CREATE TABLE writable_hits AS data.hits ENGINE=Distributed('analytics', data, hits)")
        self.cluster.map_all_hosts.assert_not_called()


@override_settings(
    SELF_MANAGED_CLICKHOUSE_CLUSTER=True,
    EE_AVAILABLE=False,
    CLOUD_DEPLOYMENT=None,
    CLICKHOUSE_DATABASE="posthog",
    CLICKHOUSE_OPS_CLUSTER="ops",
    CLICKHOUSE_WRITABLE_CLUSTER="write_pool",
)
class QueryArchiveLayoutTest(SimpleTestCase):
    def test_distributed_queries_share_a_shard_and_new_archives_have_a_retention_limit(self):
        self.assertIn(
            "Distributed('write_pool', 'posthog', 'query_log_archive_v3_buffer', sipHash64(initial_query_id))",
            WRITABLE_QUERY_LOG_ARCHIVE_V3_TABLE_SQL(),
        )
        self.assertIn(
            "Distributed('custom', 'posthog', 'query_log_archive_v3_buffer', sipHash64(initial_query_id))",
            WRITABLE_QUERY_LOG_ARCHIVE_V3_TABLE_SQL(cluster="custom"),
        )
        self.assertTrue(
            SHARDED_QUERY_LOG_ARCHIVE_V3_TABLE_SQL().endswith(
                "TTL toDateTime(initial_query_start_time) + INTERVAL 21 DAY"
            )
        )

    def test_other_deployments_keep_the_existing_ops_writer_and_retention(self):
        for flags in ({"SELF_MANAGED_CLICKHOUSE_CLUSTER": False}, {"EE_AVAILABLE": True}, {"CLOUD_DEPLOYMENT": "US"}):
            with self.subTest(flags=flags), override_settings(**flags):
                self.assertIn(
                    "Distributed('ops', 'posthog', 'query_log_archive_v3_buffer')",
                    WRITABLE_QUERY_LOG_ARCHIVE_V3_TABLE_SQL(),
                )
                self.assertNotIn("INTERVAL 21 DAY", SHARDED_QUERY_LOG_ARCHIVE_V3_TABLE_SQL())


@override_settings(
    SELF_MANAGED_LOCAL_FEATURES=True,
    SELF_MANAGED_CLICKHOUSE_CLUSTER=True,
    SELF_MANAGED_SHARD_LOGS_AND_TRACES=True,
    EE_AVAILABLE=False,
    CLOUD_DEPLOYMENT=None,
    CLICKHOUSE_DATABASE="posthog",
    CLICKHOUSE_LOGS_CLUSTER_DATABASE="posthog",
    CLICKHOUSE_CLUSTER="read_pool",
    CLICKHOUSE_WRITABLE_CLUSTER="write_pool",
    CLICKHOUSE_LOGS_CLUSTER="shared",
    CLICKHOUSE_LOGS_WRITE_CLUSTER="shared",
    TEST=False,
    E2E_TESTING=False,
)
class SignalLayoutTest(SimpleTestCase):
    def objects(self, *, sharded: bool):
        group = "01" if sharded else "noshard"
        rows = []
        for table, read, view in (
            ("logs34", "logs_distributed", "kafka_logs34_avro_mv"),
            ("trace_spans", "trace_spans_distributed", "kafka_trace_spans_avro_mv"),
        ):
            rows.append((table, "ReplicatedMergeTree", "", "", f"/clickhouse/tables/{group}/posthog.{table}", "01"))
            reader = "read_pool" if sharded else "shared"
            rows.append((read, "Distributed", f"Distributed('{reader}', 'posthog', '{table}')", "", "", "01"))
            target = table
            if sharded or table == "logs34":
                target = "writable_" + table
                route = (
                    f"Distributed('write_pool', 'posthog', '{table}', {SHARD_KEY})"
                    if sharded
                    else f"Distributed('shared', 'posthog', '{table}')"
                )
                rows.append((target, "Distributed", route + " SETTINGS background_insert_batch = 1", "", "", "01"))
            rows.append((view, "MaterializedView", "", f"posthog.{target}", "", "01"))
        return rows

    def test_fresh_install_uses_per_shard_storage_and_distinct_read_and_write_pools(self):
        for table, create, reader, writer in (
            ("logs34", LOGS34_TABLE_SQL, LOGS34_DISTRIBUTED_TABLE_SQL, WRITABLE_LOGS34_TABLE_SQL),
            ("trace_spans", TRACE_SPANS_TABLE_SQL, TRACE_SPANS_DISTRIBUTED_TABLE_SQL, writable_trace_spans_sql),
        ):
            with self.subTest(table=table):
                self.assertIn("/clickhouse/tables/{shard}/posthog." + table, create())
                self.assertIn(f"Distributed('read_pool', 'posthog', '{table}')", reader())
                self.assertIn(f"Distributed('write_pool', 'posthog', '{table}', {SHARD_KEY})", writer())
        self.assertIn(
            " TO posthog.writable_logs34",
            KAFKA_LOGS34_AVRO_MV(internal_source=False, auth_type=False, source_partition=False),
        )
        self.assertIn(" TO posthog.writable_trace_spans", KAFKA_TRACE_SPANS_AVRO_MV())

    def test_existing_layout_is_preserved_outside_the_opted_in_self_managed_stack(self):
        for config in (
            {"SELF_MANAGED_SHARD_LOGS_AND_TRACES": False},
            {"SELF_MANAGED_CLICKHOUSE_CLUSTER": False},
            {"EE_AVAILABLE": True},
            {"CLOUD_DEPLOYMENT": "EU"},
        ):
            with self.subTest(config=config), override_settings(**config):
                self.assertIn("/noshard/posthog.logs34", LOGS34_TABLE_SQL())
                self.assertIn("/noshard/posthog.trace_spans", TRACE_SPANS_TABLE_SQL())
                self.assertIn("Distributed('shared', 'posthog', 'logs34')", WRITABLE_LOGS34_TABLE_SQL())
                self.assertIn(" TO posthog.logs34", KAFKA_LOGS34_AVRO_MV())
                self.assertIn(" TO posthog.trace_spans", KAFKA_TRACE_SPANS_AVRO_MV())
                verify_signal_objects(self.objects(sharded=False), complete=True)
                with self.assertRaises(ValueError):
                    verify_signal_objects(self.objects(sharded=True), complete=False)

    def test_migration_refuses_the_wrong_storage_mode_and_checks_every_final_route(self):
        verify_signal_objects([], complete=False)
        verify_signal_objects(self.objects(sharded=True), complete=True)
        with self.assertRaisesRegex(ValueError, "layout conflicts"):
            verify_signal_objects(self.objects(sharded=False), complete=False)
        rows = self.objects(sharded=True)
        for i, row in enumerate(rows):
            with self.subTest(table=row[0]):
                with self.assertRaises(ValueError):
                    verify_signal_objects(rows[:i] + rows[i + 1 :], complete=True)
                with self.assertRaises(ValueError):
                    verify_signal_objects(
                        [*rows[:i], (row[0], row[1], "wrong", "wrong", "wrong", "01"), *rows[i + 1 :]], complete=True
                    )

    def test_writers_are_installed_on_all_hosts_before_the_first_kafka_views(self):
        for storage, writer in (
            (LOGS34_TABLE_SQL, WRITABLE_LOGS34_TABLE_SQL),
            (TRACE_SPANS_TABLE_SQL, writable_trace_spans_sql),
        ):
            with self.subTest(storage=storage.__name__):
                clickhouse = Mock(spec=ClickhouseCluster)
                migration_tools._self_managed_ddl(clickhouse, storage())
                self.assertEqual(
                    [c.args[0] for c in clickhouse.map_all_hosts.call_args_list],
                    [Query(storage()), Query(writer())],
                )
                clickhouse.reset_mock()
                with override_settings(SELF_MANAGED_SHARD_LOGS_AND_TRACES=False):
                    migration_tools._self_managed_ddl(clickhouse, storage())
                    clickhouse.map_all_hosts.assert_called_once_with(Query(storage()))

import sys
import json
import tempfile
import subprocess
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.cluster_health import (
    CACHES,
    CLICKHOUSE_GROUPS,
    GROUPS,
    REQUIRED,
    SIGNAL_TOPICS,
    ClusterChecks,
    arp_capacity,
    check_cache,
    replica_routing,
    report,
    signal_layout,
)
from tools.self_managed_deploy.operations import main, publish_health
from tools.self_managed_deploy.reader import READ_TABLES, Reader, check_readers

HOSTS = ("10.20.0.11", "10.20.0.12", "10.20.0.13")


def node():
    services = {name: {} for name in REQUIRED}
    services["clickhouse"] = {"environment": {"KAFKA_HOSTS": ",".join(f"{h}:9092" for h in HOSTS)}}
    for i, cache in enumerate(CACHES):
        services[cache] = {"environment": {"REDIS_NODE_ADDRESS": HOSTS[0], "REDIS_PORT": str(6379 + i)}}
    return services


class ArpCapacityTest(unittest.TestCase):
    def test_counts_global_entries_once_and_combines_per_cpu_overflows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            limit = root / "sys/net/ipv4/neigh/default/gc_thresh3"
            stats = root / "net/stat/arp_cache"
            self.assertIsNone(arp_capacity(root))
            limit.parent.mkdir(parents=True)
            stats.parent.mkdir(parents=True)
            limit.write_text("1024\n")
            stats.write_text("entries allocs table_fulls\n000003ff 00001111 0000000e\n000003ff 0000dead 00000002\n")
            self.assertEqual(arp_capacity(root), {"ok": 1, "entries": 1023, "limit": 1024, "overflows_total": 16})
            limit.write_text("1023\n")
            self.assertEqual(arp_capacity(root), {"ok": 0, "entries": 1023, "limit": 1023, "overflows_total": 16})
            for body in ("", "entries\n01\n", "entries table_fulls\n01 error\n", "entries table_fulls\n01\n"):
                with self.subTest(body=body):
                    stats.write_text(body)
                    self.assertIsNone(arp_capacity(root))


class ClusterChecksTest(unittest.TestCase):
    def setUp(self):
        self.cluster = ClusterChecks(["docker", "compose"], node())

    def test_rejects_incomplete_data_node_or_non_private_brokers(self):
        with self.assertRaises(ValueError):
            ClusterChecks([], {"clickhouse": {}})
        for invalid in ("10.20.0.12:9092", "127.0.0.1:9092", "169.254.169.254:9092", "192.0.2.38:80", "10.20.0.11"):
            services = node()
            hosts = services["clickhouse"]["environment"]
            hosts["KAFKA_HOSTS"] = hosts["KAFKA_HOSTS"].replace("10.20.0.11:9092", invalid)
            with self.subTest(host=invalid), self.assertRaises(ValueError):
                ClusterChecks([], services)

    def test_sentinel_and_persistence_must_agree_on_all_nodes(self):
        raw = ""
        for i in range(3):
            role = (
                "role:master\nconnected_slaves:2\nmin_slaves_good_slaves:2"
                if not i
                else "role:slave\nmaster_host:10.20.0.11\nmaster_link_status:up\nmaster_sync_in_progress:0"
            )
            raw += (
                f"OK 3 usable Sentinels\nip\n10.20.0.11\nport\n6379\nflags\nmaster\nnum-other-sentinels\n2\nnum-slaves\n2\nquorum\n2\n--info--\n{role}\n"
                "loading:0\naof_enabled:1\naof_last_write_status:ok\naof_last_bgrewrite_status:ok\nrdb_last_bgsave_status:ok\n--end--\n"
            )
        self.assertEqual(check_cache(raw, HOSTS, "6379")["ok"], 1)
        for key, new in [
            ("OK ", "NOQUORUM "),
            ("min_slaves_good_slaves:2", "min_slaves_good_slaves:1"),
            ("ip\n10.20.0.11", "ip\n10.20.0.12"),
            ("quorum\n2", "quorum\n1"),
            ("master_link_status:up", "master_link_status:down"),
            ("aof_last_write_status:ok", "aof_last_write_status:err"),
        ]:
            with self.subTest(key=key):
                self.assertEqual(check_cache(raw.replace(key, new, 1), HOSTS, "6379")["ok"], 0)
        with self.assertRaises(ValueError):
            check_cache(raw.split("--end--")[0], HOSTS, "6379")

    def test_patroni_requires_one_synchronous_standby_and_one_timeline(self):
        rows = [
            {
                "Host": h + ":5433",
                "TL": 4,
                "Role": role,
                "State": "streaming" if i else "running",
                **({"Replay Lag": 0} if i else {}),
            }
            for i, (h, role) in enumerate(zip(HOSTS, ("Leader", "Sync Standby", "Replica"), strict=True))
        ]
        with patch.object(self.cluster, "execute", return_value=json.dumps(rows)) as execute:
            self.assertEqual(self.cluster.patroni()["ok"], 1)
            for change in [
                {"TL": 3},
                {"Role": "Replica"},
                {"State": "running"},
                {"Replay Lag": 1048577},
                {"Host": rows[2]["Host"]},
            ]:
                with self.subTest(change=change):
                    execute.return_value = json.dumps([rows[0], {**rows[1], **change}, rows[2]])
                    self.assertEqual(self.cluster.patroni()["ok"], 0)

    def test_etcd_rejects_unknown_leader_or_unhealthy_member(self):
        rows = [
            {
                "Endpoint": f"http://{address}:2379",
                "Status": {
                    "header": {"member_id": i, "cluster_id": 9},
                    "leader": 1,
                    "raftTerm": 2,
                    "raftIndex": 5,
                    "raftAppliedIndex": 5,
                    "dbSize": 512,
                    "dbSizeQuota": 2048,
                },
            }
            for i, address in enumerate(HOSTS, 1)
        ]
        with patch.object(self.cluster, "execute", return_value=json.dumps(rows)) as execute:
            self.assertEqual(self.cluster.etcd()["ok"], 1)
            for change in [
                {"raftTerm": 3},
                {"leader": 2},
                {"isLearner": True},
                {"dbSize": 1900},
                {"errors": ["alarm"]},
            ]:
                with self.subTest(change=change):
                    execute.return_value = json.dumps(
                        [*rows[:2], {**rows[2], "Status": {**rows[2]["Status"], **change}}]
                    )
                    self.assertEqual(self.cluster.etcd()["ok"], 0)

    def test_redpanda_requires_replication_even_when_brokers_report_healthy(self):
        health = {
            "is_healthy": True,
            "all_nodes": [0, 1, 2],
            "nodes_down": [],
            "leaderless_count": 0,
            "under_replicated_count": 0,
        }
        topics = [
            {"name": "clickhouse_events_json", "replicas": 3, "partitions": 6},
            {"name": "personhog_updates", "replicas": 3, "partitions": 1},
            *({"name": name, "replicas": 3, "partitions": 6} for name in SIGNAL_TOPICS),
        ]
        legacy = [*topics[:-1], {**topics[-1], "partitions": 1}]
        with patch.object(self.cluster, "execute", side_effect=[json.dumps(health), json.dumps(legacy)]):
            status = self.cluster.kafka()
            self.assertEqual(status["ok"], 1)
            self.assertEqual(status["min_signal_partitions"], 1)
            self.assertEqual(status["signal_partition_warnings"], 1)
        for status, items, ok in [
            (health, topics[:-1], 0),
            (health, topics, 1),
            ({**health, "under_replicated_count": 1}, topics, 0),
            ({**health, "all_nodes": [0, 0, 1]}, topics, 0),
            (health, topics[:1], 0),
            (health, [*topics, {"name": "another", "partitions": 1, "replicas": 1}], 0),
        ]:
            with (
                self.subTest(status=status, topics=items),
                patch.object(self.cluster, "execute", side_effect=[json.dumps(status), json.dumps(items)]),
            ):
                self.assertEqual(self.cluster.kafka()["ok"], ok)

    def test_consumer_lag_is_reported_without_assuming_idle_transactions_end_at_zero(self):
        output = "".join(
            f"GROUP {name}\nSTATE Stable\nMEMBERS {6 if name in CLICKHOUSE_GROUPS else 2}\nTOTAL-LAG 1\n"
            for name in (*CLICKHOUSE_GROUPS, *GROUPS)
        )
        with patch.object(self.cluster, "execute", return_value=output) as execute:
            self.assertEqual(self.cluster.consumers()["ok"], 1)
            self.assertEqual(self.cluster.consumers()["personhog_writer_lag"], 1)
            self.assertEqual(self.cluster.consumers()["cdp_cohort_membership_consumer_members"], 2)
            self.assertEqual(self.cluster.consumers()["cdp_cohort_membership_trigger_consumer_ready"], 1)
            self.assertEqual(self.cluster.consumers()["property_defs_rs_members"], 2)
            self.assertEqual(self.cluster.consumers()["property_defs_ai_ready"], 1)
            self.assertEqual(self.cluster.consumers()["ingestion_logs_members"], 2)
            self.assertEqual(self.cluster.consumers()["ingestion_traces_ready"], 1)
            self.assertEqual(self.cluster.consumers()["clickhouse_traces_avro_lag"], 1)
            self.assertEqual(self.cluster.consumers()["clickhouse_logs_avro_new_ready"], 1)
            self.assertEqual(self.cluster.consumers()["clickhouse_metrics_avro4_ready"], 1)
            for old, new in (
                ("MEMBERS 2", "MEMBERS 1"),
                ("MEMBERS 6", "MEMBERS 2"),
                ("GROUP ingestion-traces", "GROUP other"),
                ("Stable", "PreparingRebalance"),
                ("TOTAL-LAG 1", "TOTAL-LAG -"),
                ("STATE Stable", ""),
            ):
                execute.return_value = output.replace(old, new, 1)
                self.assertEqual(self.cluster.consumers()["ok"], 0)

            execute.return_value = output.replace("STATE Stable", "STATE  \nBALANCER 1")
            self.assertEqual(self.cluster.consumers()["personhog_writer_lag"], -1)

    def test_signal_checks_require_matching_shard_paths_read_and_write_routes(self):
        key = "sipHash64(team_id,if(empty(trace_id),uuid,trace_id))"
        routes = {
            "kafka_logs_avro": "Kafka",
            "kafka_trace_spans_avro": "Kafka",
            "kafka_logs34_avro_mv": "posthog.writable_logs34",
            "kafka_trace_spans_avro_mv": "posthog.writable_trace_spans",
            "logs_distributed": "Distributed('posthog','posthog','logs34')",
            "trace_spans_distributed": "Distributed('posthog','posthog','trace_spans')",
            "writable_logs34": f"Distributed('posthog_writable','posthog','logs34',{key})",
            "writable_trace_spans": f"Distributed('posthog_writable','posthog','trace_spans',{key})",
        }
        storage = [
            {
                "shard": shard,
                "signal_storage": [
                    [name, f"/clickhouse/tables/{shard}/posthog.{name}", 3] for name in ("logs34", "trace_spans")
                ],
            }
            for shard in ("01", "02")
        ]

        def check(last_routes):
            return signal_layout(storage, [{"signal_routes": list(r.items())} for r in (routes, last_routes)], 2)

        self.assertEqual(check(routes), {"signal_layout_faults": 0, "signal_shards": 2, "signal_copies": 3})
        for name in routes:
            with self.subTest(name=name):
                self.assertEqual(check({**routes, name: "other"})["signal_layout_faults"], 1)
                self.assertEqual(check({k: v for k, v in routes.items() if k != name})["signal_layout_faults"], 1)
        storage[1]["signal_storage"] = storage[0]["signal_storage"]
        self.assertEqual(check(routes)["signal_layout_faults"], 1)

    def test_query_reader_uses_the_rendered_source_addresses_and_fails_closed_on_drift(self):
        services = node()
        services["clickhouse"]["configs"] = [{"source": "reader", "target": Reader.SNUFFLE.target}]
        xml = (
            "<yandex><users><self_managed_snuffle><networks><ip>10.20.0.21</ip><ip>10.20.0.22</ip>"
            "</networks></self_managed_snuffle></users></yandex>"
        )
        for configs in (
            {},
            {"reader": {"content": "invalid"}},
            {"reader": {"content": xml.replace("10.20.0.22", "0.0.0.0/0")}},
        ):
            with self.assertRaises(ValueError):
                ClusterChecks([], services, configs=configs)
        hosts = ClusterChecks([], services, configs={"reader": {"content": xml}}).reader_hosts
        self.assertEqual(hosts, {"10.20.0.21", "10.20.0.22"})
        members = {("01", "first"), ("02", "second")}
        rows = [{"shard": shard, "replica": replica} for shard, replica in sorted(members)]
        users = [dict(row, origins=sorted(hosts)) for row in rows]
        grants = [dict(row, entries=str(len(READ_TABLES)), readable=list(READ_TABLES)) for row in rows]
        self.assertEqual(check_readers(Mock(side_effect=[users, grants, rows, []]), members, hosts), 0)
        for name, result in (
            ("address", [[users[0], dict(users[1], origins=[*hosts, "10.20.0.23"])], grants, rows, []]),
            ("extra rights", [users, [grants[0], dict(grants[1], entries="7")], rows, []]),
            ("wrong table", [users, [grants[0], dict(grants[1], readable=[*READ_TABLES[:-1], "events"])], rows, []]),
            ("role", [users, grants, rows, rows[:1]]),
            ("profile", [users, grants, rows[1:], []]),
            ("missing reader", [users[1:], grants, rows, []]),
        ):
            with self.subTest(name=name):
                self.assertEqual(check_readers(Mock(side_effect=result), members, hosts), 1)

    def test_preference_fallbacks_remain_available_but_missing_routes_fail(self):
        members = {("01", f"node-{i}") for i in range(1, 4)}
        rows = [
            {"shard": "01", "replica": f"node-{rank}", "pool": pool, "shard_num": 1, "replica_num": rank}
            for pool, rank in (("read", 1), ("write", 3))
        ]
        self.assertEqual(
            replica_routing(rows, members), {"routing_faults": 0, "read_fallback_shards": 1, "write_fallback_shards": 1}
        )
        for invalid in (rows[:1], rows * 2, [rows[0], dict(rows[1], replica_num=0)]):
            with self.subTest(rows=invalid):
                self.assertGreater(replica_routing(invalid, members)["routing_faults"], 0)

    def test_clickhouse_checks_every_replica_in_both_shards(self):
        topology = [{"shard_num": i // 3 + 1, "host_name": f"10.20.0.{11 + i}"} for i in range(6)]
        members = [{"shard": f"{r['shard_num']:02}", "replica": f"data-{i + 1}"} for i, r in enumerate(topology)]
        replicas = [
            dict(
                r,
                tables="118",
                failed=0,
                unavailable="0",
                errors=0,
                recorded_errors="1",
                max_lost="0",
                pending_checks="0",
                event_tables="3",
                signal_storage=[
                    [name, f"/clickhouse/tables/noshard/posthog.{name}", "6"] for name in ("logs34", "trace_spans")
                ],
                lag=0,
                queue=0,
            )
            for r in members
        ]
        shared = [
            ["kafka_logs_avro", "Kafka"],
            ["kafka_trace_spans_avro", "Kafka"],
            ["kafka_logs34_avro_mv", "posthog.writable_logs34"],
            ["kafka_trace_spans_avro_mv", "posthog.trace_spans"],
            ["logs_distributed", "Distributed('posthog_single_shard','posthog','logs34')"],
            ["trace_spans_distributed", "Distributed('posthog_single_shard','posthog','trace_spans')"],
            ["writable_logs34", "Distributed('posthog_single_shard','posthog','logs34')"],
        ]
        routes = [
            dict(
                r,
                routes=6,
                extra="0",
                signal_routes=shared,
                monitoring_routes="8",
                redundant_routes="0",
                archive_routes="5",
            )
            for r in members
        ]
        disks = [dict(r, free_space="16", total_space="100") for r in members]
        distribution = [
            {
                "failed": 0,
                "files": 2,
                "pending_bytes": "148",
                "broken_files": 0,
                "broken_bytes": 0,
                "log_flush_errors": "14",
            }
        ]
        recovery = [dict(row, routes="6", recovering="0", delay_seconds=0) for row in members]
        recovery[0].update(recovering="1", delay_seconds=42)
        placement = [
            dict(members[offset + rank - 1], pool=pool, shard_num=offset // 3 + 1, replica_num=rank)
            for offset in (0, 3)
            for pool, rank in (("read", 2), ("write", 1))
        ]
        with patch.object(
            self.cluster, "query", side_effect=[topology, replicas, routes, disks, recovery, distribution, placement]
        ):
            result = self.cluster.clickhouse()
            self.assertEqual(result["ok"], 1)
            self.assertEqual(result["recorded_queue_errors"], 6)
            self.assertEqual(result["system_log_flush_errors"], 14)
            self.assertEqual(result["archive_layout_faults"], 0)
            self.assertEqual(result["routing_faults"], 0)
            self.assertEqual(result["recovering_preferred_routes"], 1)
            self.assertEqual(result["max_route_recovery_seconds"], 42)
            self.assertEqual(result["distribution_bytes"], 148)
            self.assertEqual(result["broken_distribution_files"], 0)
            self.assertEqual(result["reader_enabled"], 0)
            self.assertEqual(result["signal_shards"], 1)
            self.assertEqual(result["signal_copies"], 6)
            self.assertEqual(result["disk_warning"], 1)
        for index, change in [
            (1, {"replica": "data-1"}),
            (1, {"unavailable": "1"}),
            (1, {"lag": "61"}),
            (1, {"event_tables": 2}),
            (1, {"signal_storage": []}),
            (
                1,
                {
                    "signal_storage": [
                        [name, f"/clickhouse/tables/noshard/posthog.{name}", 3] for name in ("logs34", "trace_spans")
                    ]
                },
            ),
            (2, {"signal_routes": shared[:-1]}),
            (1, {"errors": 1}),
            (2, {"extra": "1"}),
            (2, {"routes": "5"}),
            (2, {"archive_routes": "4"}),
            (4, {"routes": "5"}),
            (6, {"shard_num": 1}),
            (6, {"pool": "read"}),
            (6, {"replica": "other"}),
            (2, {"monitoring_routes": "7"}),
            (2, {"redundant_routes": "1"}),
            (3, {"free_space": 10}),
            (5, {"failed": 1}),
            (5, {"failed": 0, "files": 0, "broken_files": 1, "broken_bytes": 123}),
        ]:
            rows = [topology, replicas, routes, disks, recovery, distribution, placement]
            rows[index] = [*rows[index][:-1], {**rows[index][-1], **change}]
            with self.subTest(index=index, change=change), patch.object(self.cluster, "query", side_effect=rows):
                self.assertEqual(self.cluster.clickhouse()["ok"], 0)

    def test_storage_checks_read_the_rules_on_each_filer_and_detect_incorrect_retention(self):
        periods = {"30d": "30d", "90d": "90d", "6m": "180d", "1y": "1y", "5y": "5y"}
        required = {
            "/": "",
            "/buckets/posthog-stage/batch-exports/": "2d",
            "/buckets/posthog-files/batch-exports/": "2d",
            **{f"/buckets/posthog/session_recordings/{key}/": value for key, value in periods.items()},
        }
        rules = [
            {"locationPrefix": path, "replication": "001", "volumeGrowthCount": 0, "ttl": ttl}
            for path, ttl in required.items()
        ]
        with patch.object(self.cluster, "execute", side_effect=lambda *_: json.dumps({"locations": rules})) as command:
            for host in HOSTS:
                self.assertEqual(self.cluster.storage_rules(host), (0, 0))
                self.assertEqual(command.call_args.args[-1], host)
                self.assertNotIn("-apply", command.call_args.args[3])
            services = node()
            services["seaweedfs"]["environment"] = {"EMAIL_ATTACHMENT_ACCESS_KEY_ID": "mail-key"}
            cluster = ClusterChecks([], services)
            with patch.object(cluster, "execute", side_effect=lambda *_: json.dumps({"locations": rules})):
                self.assertEqual(cluster.storage_rules(HOSTS[0]), (1, 0))
                rules.append(
                    {
                        "locationPrefix": "/buckets/posthog-files/email-attachments/",
                        "replication": "001",
                        "volumeGrowthCount": 0,
                        "ttl": "37d",
                    }
                )
                self.assertEqual(cluster.storage_rules(HOSTS[0]), (0, 0))
                rules[-1]["ttl"] = "2d"
                self.assertEqual(cluster.storage_rules(HOSTS[0]), (1, 0))
                rules.pop()
            rules.append({"locationPrefix": "/buckets/posthog/", "replication": "001", "volumeGrowthCount": 2})
            self.assertEqual(self.cluster.storage_rules(HOSTS[0]), (0, 1))
            rules[0]["replication"] = "000"
            rules[5]["ttl"] = "6m"
            self.assertEqual(self.cluster.storage_rules(HOSTS[0]), (2, 1))
            rules[6] = dict(rules[1])
            self.assertEqual(self.cluster.storage_rules(HOSTS[0]), (4, 1))

    def test_seaweedfs_detects_exhausted_slots_and_missing_copies_even_when_http_is_healthy(self):
        peers = [h + ":9333.19333" for h in HOSTS]
        nodes = [{"Url": host + ":8084", "Volumes": 2, "Max": 10} for host in HOSTS]

        def status(host, path):
            i = HOSTS.index(host)
            if path == "9333/cluster/status":
                return {"IsLeader": i == 0, "Leader": peers[0], "Peers": [p for p in peers if p != peers[i]]}
            if path == "8084/status":
                return {
                    "Volumes": [
                        {
                            "Id": v,
                            "ReplicaPlacement": {"node": 1},
                            "Size": 8,
                            "FileCount": 0,
                            "DeleteCount": 0,
                            **overrides.get((i, v), {}),
                        }
                        for v in volumes[i]
                    ]
                }
            self.assertEqual(path, "9333/dir/status")
            return {"Topology": {"DataCenters": [{"Racks": [{"DataNodes": nodes}]}]}}

        volumes = [[1, 2], [2, 3], [1, 3]]
        overrides = {}
        with (
            patch.object(self.cluster, "http", side_effect=status),
            patch.object(self.cluster, "storage_rules", return_value=(0, 0)) as rules,
            patch.object(self.cluster, "execute", return_value="200"),
        ):
            healthy = self.cluster.seaweedfs()
            self.assertEqual(healthy["ok"], 1)
            self.assertEqual(healthy["configured_filers"], 3)
            self.assertEqual([call.args[0] for call in rules.call_args_list], list(HOSTS))
            rules.side_effect = [(0, 0), (1, 0), (0, 1)]
            invalid = self.cluster.seaweedfs()
            self.assertEqual(invalid["ok"], 0)
            self.assertEqual(invalid["configured_filers"], 1)
            self.assertEqual(invalid["invalid_rules"], 1)
            self.assertEqual(invalid["fixed_growth_rules"], 1)
            rules.side_effect = None
            self.assertEqual(healthy["empty_volumes"], 3)
            self.assertEqual(healthy["replica_stat_mismatches"], 0)
            overrides[(0, 1)] = {"FileCount": 1, "Size": 2048}
            overrides[(0, 2)] = overrides[(1, 2)] = {"DeleteCount": 1}
            stats = self.cluster.seaweedfs()
            self.assertEqual(stats["ok"], 1)
            self.assertEqual(stats["replica_stat_mismatches"], 1)
            self.assertEqual(stats["empty_volumes"], 1)
            overrides.clear()
            nodes[0]["Max"] = nodes[1]["Max"] = 2
            self.assertEqual(self.cluster.seaweedfs()["ok"], 0)
            nodes[0]["Max"] = nodes[1]["Max"] = 10
            volumes[1] = [2, 2]
            result = self.cluster.seaweedfs()
            self.assertEqual(result["ok"], 0)
            self.assertEqual(result["incorrect_copy_count"], 1)
            self.assertEqual(result["empty_volumes"], 2)

    def test_temporal_must_serve_the_same_cluster(self):
        healthy = json.dumps({"status": "SERVING"})
        identity = json.dumps({"clusterId": "example"})
        with patch.object(self.cluster, "execute", side_effect=[healthy, identity] * 3):
            self.assertEqual(self.cluster.temporal()["ok"], 1)
        with patch.object(
            self.cluster,
            "execute",
            side_effect=[healthy, identity] * 2 + [healthy, json.dumps({"clusterId": "distinct"})],
        ):
            self.assertEqual(self.cluster.temporal()["ok"], 0)

    def test_partial_outage_reports_other_checks_and_hides_raw_errors(self):
        def fail(service, *args):
            if service == "zookeeper":
                return "imok\n"
            if service == "redpanda":
                return "malformed response example-secret"
            raise subprocess.TimeoutExpired("example-secret", 20)

        with patch.object(self.cluster, "execute", side_effect=fail):
            results = self.cluster.collect()
        self.assertEqual(results["zookeeper"]["ok"], 1)
        self.assertEqual(results["postgresql"]["probe_error"], 1)
        self.assertEqual(results["kafka"]["probe_error"], 1)
        self.assertEqual(results["personhog"]["probe_error"], 1)
        for prometheus in (True, False):
            with redirect_stdout(StringIO()) as stream:
                self.assertEqual(report(results, prometheus), 1)
            self.assertNotIn("example-secret", stream.getvalue())
            if prometheus:
                self.assertIn("posthog_cluster_zookeeper_ok 1\n", stream.getvalue())
                self.assertIn("posthog_cluster_ok 0\n", stream.getvalue())
            else:
                self.assertEqual(json.loads(stream.getvalue())["checks"], results)

    def test_cluster_check_runs_only_read_operations_and_fails_for_missing_local_service(self):
        services = node()
        args = ["cluster-check", "--compose", str(Path("data-1.json")), "--prometheus"]
        for missing in (None, "temporal"):
            output = "\n".join(
                json.dumps({"Service": s, "State": "running", "Health": "healthy"}) for s in services if s != missing
            )
            with (
                self.subTest(missing=missing),
                patch(
                    "tools.self_managed_deploy.operations.arp_capacity",
                    return_value={"ok": 1, "entries": 81, "limit": 1024, "overflows_total": 23},
                ),
                patch(
                    "subprocess.run", side_effect=[Mock(stdout=json.dumps({"services": services})), Mock(stdout=output)]
                ) as run,
                patch.object(ClusterChecks, "collect", return_value={"etcd": {"ok": 1}}),
                redirect_stdout(StringIO()) as stream,
                redirect_stderr(StringIO()),
            ):
                self.assertEqual(main(args), int(bool(missing)))
                self.assertIn(f"posthog_cluster_containers_ok {int(not missing)}\n", stream.getvalue())
                self.assertIn("posthog_cluster_arp_entries 81\n", stream.getvalue())
                self.assertIn("posthog_cluster_arp_limit 1024\n", stream.getvalue())
                self.assertIn("posthog_cluster_arp_overflows_total 23\n", stream.getvalue())
                self.assertEqual(len(run.call_args_list), 2)
                for call, action in zip(run.call_args_list, ["config", "ps"], strict=True):
                    self.assertEqual(call.args[0][:4], ["docker", "compose", "--profile", "temporal"])
                    self.assertIn(action, call.args[0])

    def test_textfile_replaces_stale_success_on_probe_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "posthog.prom"
            args = ["cluster-check", "--compose", "data-1.json", "--textfile-directory", directory]

            def success(*args, **kwargs):
                return report({"kafka": {"ok": 1}}, prometheus=True)

            with patch("tools.self_managed_deploy.operations.run_operation", side_effect=success):
                self.assertEqual(main(args), 0)
            self.assertIn("posthog_cluster_kafka_ok 1\n", target.read_text())
            self.assertRegex(target.read_text(), r"posthog_cluster_sample_timestamp_seconds \d+\n")
            with (
                patch(
                    "subprocess.run", side_effect=subprocess.CalledProcessError(1, "config", stderr="example-secret")
                ),
                redirect_stderr(StringIO()),
            ):
                self.assertNotEqual(main(args), 0)
            self.assertIn("posthog_cluster_ok 0\n", target.read_text())
            self.assertIn("posthog_cluster_export_error 1\n", target.read_text())
            self.assertNotIn("example-secret", target.read_text())
            self.assertNotIn("kafka_ok", target.read_text())
            self.assertEqual(list(Path(directory).iterdir()), [target])

    def test_textfile_describes_counters_and_unavailable_consumer_lag(self):
        with tempfile.TemporaryDirectory() as directory:
            metrics = {"arp": {"ok": 1, "overflows_total": 2}, "consumers": {"ok": 0, "example_lag": -1}}
            self.assertEqual(publish_health(Path(directory), lambda: report(metrics, True)), 1)
            text = (Path(directory) / "posthog.prom").read_text()
            self.assertIn("# TYPE posthog_cluster_arp_overflows_total counter\n", text)
            self.assertIn("Total offset lag for Kafka group example, or -1 when unavailable.", text)
            self.assertIn("# TYPE posthog_cluster_consumers_example_lag gauge\n", text)
            samples = [line for line in text.splitlines() if not line.startswith("#")]
            self.assertEqual(text.count("# HELP "), len(samples))
            self.assertIn("posthog_cluster_export_error 0", samples)

    def test_textfile_avoids_reserved_histogram_metric_suffixes(self):
        with tempfile.TemporaryDirectory() as directory:
            checks = {
                "clickhouse": {"ok": 1, "max_lost_part_count": 5},
                "seaweedfs": {"ok": 1, "incorrect_copy_count": 0},
            }
            self.assertEqual(publish_health(Path(directory), lambda: report(checks, True)), 0)
            text = (Path(directory) / "posthog.prom").read_text()
            self.assertIn("posthog_cluster_clickhouse_max_lost_parts 5", text)
            self.assertIn("posthog_cluster_seaweedfs_volumes_with_incorrect_copies 0", text)
            self.assertNotIn("_count ", text)
            checks["clickhouse"]["max_lost_parts"] = 0
            self.assertEqual(publish_health(Path(directory), lambda: report(checks, True)), 1)
            self.assertNotIn("max_lost", (Path(directory) / "posthog.prom").read_text())

    def test_invalid_probe_output_cannot_publish_duplicate_timestamps_or_leak_errors(self):
        with tempfile.TemporaryDirectory() as directory:

            def invalid():
                sys.stdout.write("posthog_cluster_ok 1\nposthog_cluster_sample_timestamp_seconds 99\n")
                return 0

            for probe in (invalid, Mock(side_effect=RuntimeError("synthetic failure"))):
                self.assertEqual(publish_health(Path(directory), probe), 1)
                data = (Path(directory) / "posthog.prom").read_text()
                self.assertIn("posthog_cluster_ok 0", data)
                self.assertIn("posthog_cluster_export_error 1", data)
                self.assertNotIn("synthetic failure", data)
                self.assertNotIn("sample_timestamp_seconds 99", data)

    def test_textfile_is_read_only_and_requires_a_trusted_directory(self):
        with tempfile.TemporaryDirectory() as directory, patch("subprocess.run") as run, redirect_stderr(StringIO()):
            for action in ("up", "migrate", "build"):
                with self.subTest(action=action):
                    self.assertNotEqual(main([action, "--compose", "app.json", "--textfile-directory", directory]), 0)
            Path(directory).chmod(0o777)
            self.assertNotEqual(main(["app-check", "--compose", "app.json", "--textfile-directory", directory]), 0)
            run.assert_not_called()

    def test_config_error_does_not_print_compose_secrets(self):
        error = subprocess.CalledProcessError(1, "config", stderr="example-secret")
        with patch("subprocess.run", side_effect=error), redirect_stderr(StringIO()) as stream:
            self.assertNotEqual(main(["cluster-check", "--compose", "data-1.json"]), 0)
        self.assertNotIn("example-secret", stream.getvalue())

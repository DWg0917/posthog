import unittest

from tools.self_managed_deploy.state_probe import cache_node_ready


class CacheReadinessTest(unittest.TestCase):
    def test_persistence_failure_stops_the_drill_even_when_replication_is_healthy(self):
        primary = (
            "# Replication\r\nrole:master\r\nconnected_slaves:2\r\nmin_slaves_good_slaves:2\r\n"
            "# Persistence\r\nloading:0\r\naof_enabled:1\r\naof_last_write_status:ok\r\n"
            "aof_last_bgrewrite_status:ok\r\nrdb_last_bgsave_status:ok\r\n"
        )
        self.assertTrue(cache_node_ready(primary, replica_of=None))
        for change, value in (
            ("aof_last_write_status:ok", "aof_last_write_status:err"),
            ("rdb_last_bgsave_status:ok", "rdb_last_bgsave_status:err"),
            ("aof_enabled:1", "aof_enabled:0"),
            ("aof_last_bgrewrite_status:ok", ""),
            ("connected_slaves:2", "connected_slaves:1"),
            ("min_slaves_good_slaves:2", "min_slaves_good_slaves:0"),
            ("min_slaves_good_slaves:2", ""),
        ):
            with self.subTest(change=change):
                self.assertFalse(cache_node_ready(primary.replace(change, value), replica_of=None))

    def test_replica_must_be_synced_to_the_elected_primary(self):
        replica = (
            "role:slave\nmaster_host:10.0.0.1\nmaster_link_status:up\nmaster_sync_in_progress:0\n"
            "loading:0\naof_enabled:1\naof_last_write_status:ok\naof_last_bgrewrite_status:ok\nrdb_last_bgsave_status:ok\n"
        )
        self.assertTrue(cache_node_ready(replica, replica_of="10.0.0.1"))
        self.assertFalse(cache_node_ready(replica, replica_of="10.0.0.2"))
        self.assertFalse(cache_node_ready(replica.replace("status:up", "status:down"), replica_of="10.0.0.1"))
        self.assertFalse(cache_node_ready(replica.replace("in_progress:0", "in_progress:1"), replica_of="10.0.0.1"))

import os
import tempfile
import subprocess
from pathlib import Path

import unittest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
INIT_SCRIPT = REPOSITORY_ROOT / "docker/kafka/init-topics.sh"


class KafkaTopicInitializationTest(unittest.TestCase):
    def run_initializer(
        self,
        replication_factor: str,
        existing_topics: str,
        partitions: str = "1",
        *,
        existing_replicas: str = "1",
        cleanup: str = "delete",
        existing_partitions: str = "1",
        skip_bootstrap: bool = False,
        managed: bool = False,
    ) -> tuple[str, str]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bin_directory = root / "bin"
            bin_directory.mkdir()
            rpk_log = root / "rpk.log"
            topics_file = root / "topics.txt"
            topics_file.write_text(
                "sample_topic\nclickhouse_events_json\nevents_plugin_ingestion\nclickhouse_logs\nclickhouse_traces\nclickhouse_metrics\n"
            )
            rpk = bin_directory / "rpk"
            rpk.write_text(
                "#!/bin/sh\n"
                'printf \'%s\\n\' "$*" >> "$RPK_LOG"\n'
                "if [ \"$1 $2\" = 'topic list' ]; then\n"
                '  for topic in $EXISTING_TOPICS; do echo "$topic $EXISTING_PARTITIONS $EXISTING_REPLICAS"; done\n  exit 0\nfi\nif [ "$1 $2" = \'topic describe\' ]; then echo "cleanup.policy $CLEANUP DYNAMIC_TOPIC_CONFIG"; fi\nexit 0\n'
            )
            rpk.chmod(0o755)
            environment = {
                **os.environ,
                "PATH": f"{bin_directory}:{os.environ['PATH']}",
                "RPK_LOG": str(rpk_log),
                "KAFKA_HOSTS": "broker-1:9092,broker-2:9092,broker-3:9092",
                "KAFKA_TOPIC_REPLICATION_FACTOR": replication_factor,
                "KAFKA_EVENT_PARTITIONS": partitions,
                "KAFKA_MANAGED_TOPICS": "1" if managed else "0",
                "KAFKA_TOPIC_LIST_FILE": str(topics_file),
                "EXISTING_TOPICS": existing_topics,
                "EXISTING_REPLICAS": existing_replicas,
                "CLEANUP": cleanup,
                "EXISTING_PARTITIONS": existing_partitions,
                "PERSONHOG_SKIP_BOOTSTRAP": "1" if skip_bootstrap else "0",
            }

            result = subprocess.run(
                ["/bin/sh", str(INIT_SCRIPT)], capture_output=True, check=True, text=True, env=environment
            )
            return result.stdout, rpk_log.read_text()

    def test_managed_single_broker_retains_person_state_and_checks_existing_layout(self):
        _, commands = self.run_initializer("1", "", managed=True)
        self.assertIn("cleanup.policy=compact ", commands)
        self.assertNotIn("cleanup.policy=compact,delete", commands)
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_initializer("1", "personhog_updates", existing_partitions="2", managed=True)
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_initializer("1", "clickhouse_events_json", partitions="6", managed=True)
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_initializer("1", "clickhouse_events_json", existing_replicas="3", managed=True)

    def test_does_not_change_a_retired_changelog_on_rerun(self):
        for existing in ("personhog_updates", ""):
            with self.subTest(existing=existing):
                _, commands = self.run_initializer("3", existing, existing_partitions="6", skip_bootstrap=True)
                self.assertNotIn("personhog_updates", commands)
                self.assertIn("personhog_changelog_relay_dlq", commands)

    def test_bootstrap_topic_partition_count_must_match_etcd(self):
        with self.assertRaises(subprocess.CalledProcessError) as failure:
            self.run_initializer("3", "personhog_updates", existing_partitions="2")
        self.assertIn("exactly one partition", failure.exception.stderr)

    def test_main_events_and_otlp_signals_share_the_ingestion_partition_count(self) -> None:
        _, commands = self.run_initializer("3", "", partitions="6")
        topics = (
            "events_plugin_ingestion",
            "clickhouse_events_json",
            "logs_ingestion",
            "clickhouse_logs",
            "ingestion-traces",
            "clickhouse_traces",
            "metrics_ingestion",
            "clickhouse_metrics",
        )
        for topic in topics:
            self.assertIn(
                f"topic create {topic} --brokers broker-1:9092,broker-2:9092,broker-3:9092 -p 6 -r 3", commands
            )
        self.assertEqual(commands.count("-p 6 -r 3"), len(topics))
        self.assertIn(
            "topic create personhog_updates --brokers broker-1:9092,broker-2:9092,broker-3:9092 -p 1 -r 3", commands
        )
        self.assertNotIn("add-partitions", commands)

    def test_older_single_partition_signals_are_left_in_place(self):
        _, commands = self.run_initializer("3", "logs_ingestion clickhouse_logs", partitions="6", existing_replicas="3")
        self.assertNotIn("topic create logs_ingestion ", commands)
        self.assertNotIn("topic create clickhouse_logs ", commands)
        self.assertNotIn("topic alter-config clickhouse_logs ", commands)
        self.assertNotIn("add-partitions", commands)

    def test_invalid_partition_counts_fail_before_cluster_changes(self) -> None:
        for value in ("0", "-1", "1000", "1.5"):
            with self.subTest(value=value), self.assertRaises(subprocess.CalledProcessError):
                self.run_initializer("3", "", partitions=value)

    def test_creates_new_topics_with_configured_replication_factor(self) -> None:
        _, commands = self.run_initializer("3", "")

        self.assertNotIn("cluster config set", commands)
        self.assertIn("topic create flags_cache_invalidation_dlq ", commands)
        self.assertIn(
            "topic create sample_topic --brokers broker-1:9092,broker-2:9092,broker-3:9092 -p 1 -r 3", commands
        )

    def test_updates_only_existing_topics_that_need_more_replicas(self) -> None:
        _, commands = self.run_initializer("3", "sample_topic")

        self.assertIn(
            "topic alter-config sample_topic --brokers broker-1:9092,broker-2:9092,broker-3:9092 --set replication.factor=3",
            commands,
        )
        self.assertNotIn("topic create sample_topic ", commands)

    def test_skips_replicated_topics_and_configured_cleanup_policy(self) -> None:
        topics = "sample_topic clickhouse_events_json events_plugin_ingestion personhog_updates"
        _, commands = self.run_initializer("3", topics, existing_replicas="3", cleanup="compact")
        self.assertNotIn("topic alter-config", commands)
        self.assertNotIn("topic create clickhouse_events_json ", commands)
        self.assertEqual(commands.count("topic list "), 1)

    def test_ha_changelog_cannot_expire_unpersisted_records_with_regular_event_retention(self):
        _, commands = self.run_initializer("3", "personhog_updates", existing_replicas="3", cleanup="compact,delete")
        self.assertIn("--set cleanup.policy=compact --brokers", commands)

    def test_hobby_default_does_not_change_existing_topic_replication(self) -> None:
        _, commands = self.run_initializer("1", "sample_topic personhog_updates", existing_replicas="3")

        self.assertNotIn("replication.factor=", commands)
        self.assertIn("topic alter-config personhog_updates --set cleanup.policy=compact,delete", commands)
        self.assertNotIn("cluster config set", commands)

    def test_fails_on_incomplete_topic_metadata(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_initializer("3", "sample_topic", existing_replicas="unavailable")


if __name__ == "__main__":
    unittest.main()

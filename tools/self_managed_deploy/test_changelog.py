import json
import base64
import subprocess

import unittest
from unittest.mock import patch

from tools.self_managed_deploy.changelog import BOOTSTRAP, KEY, generations, initialize_kafka, read_changelog

ACTIVE = {
    **BOOTSTRAP,
    "epoch": 3,
    "topic": "personhog_updates_v3",
    "partitions": 6,
    "draining": [{"topic": "personhog_updates_v2", "epoch": 2, "partitions": 3}],
}


def services():
    return {
        "personhog-etcd-init": {
            "entrypoint": ["etcdctl", "--endpoints=http://example.com:2379", "txn"],
            "environment": {"PERSONHOG_INITIAL_CHANGELOG": json.dumps(BOOTSTRAP)},
        },
        "kafka-init": {"environment": {"KAFKA_HOSTS": "example.com:9092", "KAFKA_TOPIC_REPLICATION_FACTOR": "3"}},
    }


def topic_layout(config):
    return [{"name": name, "partitions": n, "replicas": 3} for name, n in generations(config).items()]


def state(config):
    data = {"header": {"revision": 123}}
    if config is not None:
        data["kvs"] = [
            {
                "key": base64.b64encode(KEY.encode()).decode(),
                "value": base64.b64encode(json.dumps(config).encode()).decode(),
            }
        ]
        data["count"] = 1
    return json.dumps(data)


class PersonHogChangelogTest(unittest.TestCase):
    def run_setup(self, current, final, metadata, policy="compact"):
        states = iter([current, final])

        def respond(command, **kwargs):
            if command[-1] == "--write-out=json":
                output = state(next(states))
            elif command[-1] == "json":
                output = json.dumps(metadata)
            elif command[-1] == "-c":
                output = f"cleanup.policy  {policy}   DYNAMIC_TOPIC_CONFIG\n"
            else:
                output = ""
            return subprocess.CompletedProcess(command, 0, output)

        with patch("tools.self_managed_deploy.changelog.subprocess.run", side_effect=respond) as run:
            self.commands = run.call_args_list
            initialize_kafka(["docker", "compose"], services())

    def test_new_deployment_checks_metadata_before_conditional_initialization(self):
        self.run_setup(None, BOOTSTRAP, topic_layout(BOOTSTRAP))
        stages = [call.args[0][-1] for call in self.commands]
        self.assertEqual(
            stages[:6], ["--write-out=json", "kafka-init", "json", "-c", "personhog-etcd-init", "--write-out=json"]
        )
        seed = self.commands[4]
        self.assertIn("-T", seed.args[0])
        self.assertTrue(seed.kwargs["input"].startswith('version("/personhog/config/changelog") = "0"\n\nput '))
        self.assertNotIn("PERSONHOG_SKIP_BOOTSTRAP=1", self.commands[1].args[0])

    def test_rerun_checks_draining_generations_and_never_recreates_retired_topics(self):
        self.run_setup(ACTIVE, ACTIVE, topic_layout(ACTIVE))
        commands = [call.args[0] for call in self.commands]
        self.assertEqual(
            [cmd[-2] for cmd in commands if cmd[-1] == "-c"], ["personhog_updates_v3", "personhog_updates_v2"]
        )
        self.assertIn("PERSONHOG_SKIP_BOOTSTRAP=1", next(cmd for cmd in commands if cmd[-1] == "kafka-init"))
        self.assertFalse(any(cmd[-1] == "personhog-etcd-init" for cmd in commands))

    def test_incomplete_or_divergent_topic_metadata_prevents_etcd_seed(self):
        for layout, policy in [
            ([], "compact"),
            ([{"name": "personhog_updates", "partitions": 2, "replicas": 3}], "compact"),
            ([{"name": "personhog_updates", "partitions": 1, "replicas": 1}], "compact"),
            (topic_layout(BOOTSTRAP), "compact,delete"),
        ]:
            with self.subTest(metadata=layout, policy=policy):
                with self.assertRaises(ValueError):
                    self.run_setup(None, BOOTSTRAP, layout, policy)
                self.assertFalse(any("input" in call.kwargs for call in self.commands))

    def test_missing_draining_topic_does_not_recreate_it(self):
        with self.assertRaisesRegex(ValueError, "personhog_updates_v2"):
            self.run_setup(ACTIVE, ACTIVE, topic_layout(ACTIVE)[:1])
        self.assertFalse(any(call.args[0][-1] == "kafka-init" for call in self.commands))

    def test_check_configuration_after_a_concurrent_update(self):
        with self.assertRaisesRegex(ValueError, "personhog_updates_v3"):
            self.run_setup(None, ACTIVE, topic_layout(BOOTSTRAP))
        with self.assertRaisesRegex(ValueError, "no changelog"):
            self.run_setup(ACTIVE, None, topic_layout(ACTIVE))

    def test_refuses_unsafe_configurations(self):
        for changed in [
            {"epoch": True},
            {"partitions": 0},
            {"partitions": 1.0},
            {"topic": "-name"},
            {"topic": "not a topic"},
            {"writer_group": ""},
            {"retire_groups": []},
            {"cluster": {"brokers": "example.com:9092"}},
            {"draining": [{"topic": ACTIVE["topic"], "epoch": 1, "partitions": 2}]},
            {"draining": [{"topic": "abc", "epoch": 3, "partitions": 2}]},
            {"draining": [{"topic": "abc", "epoch": 4, "partitions": 2}]},
        ]:
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                generations({**ACTIVE, **changed})

    def test_empty_etcd_value_is_not_a_missing_key(self):
        with patch("tools.self_managed_deploy.changelog.subprocess.run") as run:
            data = json.loads(state(BOOTSTRAP))
            del data["kvs"][0]["value"]
            run.return_value.stdout = json.dumps(data)
            with self.assertRaises(ValueError):
                read_changelog([], "--endpoints=http://example.com:2379")

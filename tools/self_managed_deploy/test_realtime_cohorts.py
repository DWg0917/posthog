import json
import tempfile
from pathlib import Path

import unittest
from unittest.mock import Mock

from tools.self_managed_deploy.app_lab import DOMAIN, prepare_app
from tools.self_managed_deploy.realtime_cohorts import (
    INPUTS,
    PARTITIONS,
    PROCESSOR,
    RETENTION_MS,
    SEED_INPUTS,
    SEEDER,
    SHUFFLER,
    ensure_inputs,
    initialize_cohort_inputs,
    team_scope,
)
from tools.self_managed_deploy.renderer import render_multihost_compose
from tools.self_managed_deploy.test_renderer import ENDPOINTS, compose_config


def render(*, lab=True, **overrides):
    config = compose_config()
    config["services"].update(
        {
            "personhog-publisher": {
                "image": "publisher",
                "environment": {"PERSON_DISTINCT_ID_TOPIC": "clickhouse_person_distinct_id"},
                "build": {"args": {"BIN": "personhog-publisher"}},
            },
            "plugins": {"image": "plugins", "environment": {}},
            "personhog-leader": {"image": "leader", "networks": {"default": None}},
        }
    )
    endpoints = {
        **ENDPOINTS,
        "domain": DOMAIN,
        "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"},
        "realtime_cohort_teams": [7, 2],
        "dedicated_cohort_database": True,
        "cohort_checkpoint_access_key_id": "test-cohort-key",
        "cohort_checkpoint_secret_access_key": "test-cohort-secret",
        **overrides,
    }
    if not lab:
        return render_multihost_compose(config, endpoints, "lb", "app-1")
    with tempfile.TemporaryDirectory() as root:
        return prepare_app(config, endpoints, Path(root), "posthog-cluster-lab", cached_workers=False, dual_app=True)


class TestCohortDeployment(unittest.TestCase):
    def test_only_the_guarded_processor_shares_ownership_and_checkpoint_identity(self):
        app = render()
        for i, prefix in enumerate(("", "second-"), 1):
            processor = app["services"][prefix + PROCESSOR]
            shuffler = app["services"][prefix + SHUFFLER]
            publisher = app["services"][prefix + "personhog-publisher"]["environment"]
            env = processor["environment"]
            self.assertEqual(processor["image"], "private-posthog-cohort-stream-processor:leased")
            self.assertNotIn("build", processor)
            self.assertEqual(processor["pull_policy"], "never")
            self.assertEqual(env["COHORT_HOST_ID"], f"app-{i}")
            self.assertEqual(env["POD_NAME"], "cohort-stream-processor-0")
            self.assertEqual(env["COHORT_POD_COUNT"], "1")
            self.assertEqual(env["COHORT_PARTITION_COUNT"], "64")
            self.assertEqual(env["ETCD_ENDPOINTS"], ENDPOINTS["etcd_endpoints"])
            self.assertEqual(env["WIPE_STORE_ON_START"], "false")
            self.assertEqual(env["DURABLE_RESTORE_ENABLED"], "true")
            self.assertEqual(env["CHECKPOINT_S3_ENDPOINT"], f"http://{prefix}seaweedfs-router:8333")
            self.assertEqual(env["CHECKPOINT_S3_BUCKET"], "posthog-cohorts")
            self.assertEqual(env["CHECKPOINT_S3_ACCESS_KEY_ID"], "test-cohort-key")
            self.assertEqual(processor["volumes"][0]["source"], prefix + "cohort-processor-state")
            self.assertIn(prefix + "cohort-processor-state", app["volumes"])
            self.assertEqual(publisher["PERSON_MERGE_EVENTS_TEAM_ALLOWLIST"], "2,7")
            self.assertEqual(publisher["PERSON_MERGE_EVENTS_TOPIC"], INPUTS[1])
            self.assertEqual(shuffler["environment"]["OUTPUT_TOPIC"], INPUTS[0])
            self.assertEqual(shuffler["environment"]["KAFKA_CONSUMER_OFFSET_RESET"], "earliest")
            for worker in (processor, shuffler):
                self.assertEqual(worker["environment"]["REALTIME_COHORT_TEAM_ALLOWLIST"], "2,7")
                self.assertEqual(worker["environment"]["KAFKA_HOSTS"], ENDPOINTS["kafka_hosts"])
                self.assertNotIn("ports", worker)
            for service in (SHUFFLER, "web", "plugins", "feature-flags", "personhog-publisher"):
                self.assertNotIn("test-cohort-secret", json.dumps(app["services"][prefix + service]))
            self.assertNotIn(
                "REALTIME_COHORT_EVALUATION_TEAM_IDS", app["services"][prefix + "feature-flags"]["environment"]
            )

    def test_source_build_requires_the_lease_guard(self):
        processor = render(lab=False)["services"][PROCESSOR]
        self.assertEqual(processor["build"]["args"]["BUILD_FEATURES"], PROCESSOR + "/self-managed")
        self.assertEqual(processor["image"], "private-posthog-cohort-stream-processor:leased")

    def test_invalid_or_ambiguous_inputs_fail_before_start(self):
        for values in (
            {"dedicated_cohort_database": False},
            {"cohort_checkpoint_access_key_id": ENDPOINTS["object_storage_access_key_id"]},
            {"cohort_checkpoint_secret_access_key": ENDPOINTS["batch_export_stage_secret_access_key"]},
            {"cohort_checkpoint_secret_access_key": None},
            {"service_environment_overrides": {"personhog-publisher": {"PERSON_MERGE_EVENTS_TEAM_ALLOWLIST": "*"}}},
            {"service_environment_overrides": {PROCESSOR: {"COHORT_POD_COUNT": "2"}}},
        ):
            with self.subTest(values=values), self.assertRaises(ValueError):
                render(**values)

    def test_backfill_reads_only_through_the_local_router_and_streams_reconcile_markers(self):
        app = render(
            realtime_cohort_mode="backfill", cohort_register_verified=True, clickhouse_cohorts_password="f" * 64
        )
        for prefix in ("", "second-"):
            worker = app["services"][prefix + SEEDER]
            self.assertNotIn("ports", worker)
            env = worker["environment"]
            self.assertNotIn(ENDPOINTS["clickhouse_password"], env.values())
            self.assertEqual(env["CLICKHOUSE_PASSWORD"], "f" * 64)
            self.assertEqual(env["CLICKHOUSE_USER"], "self_managed_cohorts")
            self.assertEqual(env["CLICKHOUSE_HOST"], prefix + "app-clickhouse-router")
            self.assertEqual(env["SEEDER_SCAN_SHADOW_COMPARE"], "false")
            self.assertEqual(env["SEEDER_RECONCILE_OBSERVER_ENABLED"], "true")
            self.assertEqual(env["SEEDER_RECONCILE_AUTO_DISPATCH_ENABLED"], "true")
            processor = app["services"][prefix + PROCESSOR]["environment"]
            for service in (processor, env):
                self.assertEqual(service["COHORT_STREAM_SEED_EVENTS_TOPIC"], SEED_INPUTS[0])
                self.assertEqual(service["COHORT_RECONCILE_MARKERS_TOPIC"], SEED_INPUTS[1])
            self.assertEqual(processor["COHORT_SEED_CONSUMER_ENABLED"], "true")
            self.assertEqual(processor["COHORT_SEED_RECONCILE_ENABLED"], "true")
            self.assertEqual(processor["COHORT_SEED_PERSON_APPLY_ENABLED"], "true")
            self.assertEqual(
                app["services"][prefix + "plugins"]["environment"]["COHORT_MEMBERSHIP_SWEEP_ENABLED"], "true"
            )
            self.assertNotIn("BEHAVIORAL_BACKFILL_FINALIZER_ENABLED", app["services"][prefix + "worker"]["environment"])
            self.assertNotIn(
                "REALTIME_COHORT_EVALUATION_TEAM_IDS", app["services"][prefix + "feature-flags"]["environment"]
            )

    def test_rejects_unverified_register_and_reused_credentials(self):
        for options in (
            {"realtime_cohort_mode": "all"},
            {"realtime_cohort_mode": "backfill"},
            {"realtime_cohort_mode": "serve", "cohort_register_verified": "false"},
            {
                "realtime_cohort_mode": "backfill",
                "cohort_register_verified": True,
                "clickhouse_snuffle_password": "f" * 64,
                "clickhouse_cohorts_password": "f" * 64,
            },
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                render(**options)

    def test_serving_uses_the_same_projects_for_flags_trigger_and_stamp_invalidation(self):
        options = {
            "realtime_cohort_mode": "serve",
            "cohort_register_verified": True,
            "clickhouse_cohorts_password": "f" * 64,
        }
        for value in (None, True, 0, -128, "500", 2**63):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "cohort_person_seed_budget_bytes"):
                render(**options, cohort_person_seed_budget_bytes=value)
        app = render(**options, cohort_person_seed_budget_bytes=1048576)
        for prefix in ("", "second-"):
            flags = app["services"][prefix + "feature-flags"]["environment"]
            self.assertEqual(flags["REALTIME_COHORT_EVALUATION_TEAM_IDS"], "2,7")
            self.assertEqual(flags["REALTIME_COHORT_MEMBERSHIP_STAMP_POLICY"], "events_or_calculation_stamp")
            for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
                env = app["services"][prefix + name]["environment"]
                self.assertEqual(env["REALTIME_COHORT_TEAM_ALLOWLIST"], "2,7")
                self.assertEqual(env["COHORT_BACKFILL_TRIGGER_TEAM_ALLOWLIST"], "2,7")
                self.assertEqual(env["BEHAVIORAL_BACKFILL_PERSON_TOPIC_BYTES_BUDGET"], "1048576")
                self.assertEqual(env["BEHAVIORAL_BACKFILL_FINALIZER_ENABLED"], "true")
                self.assertIn("realtime-cohort-flag-targeting", env["PERSISTED_FEATURE_FLAGS"].split(","))
                self.assertIn("realtime-cohort-flag-targeting", env["POSTHOG_FEATURE_FLAGS_FORCE_ENABLED"].split(","))

    def test_only_explicit_scopes(self):
        self.assertEqual(team_scope("*"), "*")
        self.assertEqual(team_scope([7, 1]), "1,7")
        for value in ("", True, 7, None, "1,2", [], [0], [True], [2**31], [1, 1], ["*"]):
            with self.subTest(value=value), self.assertRaises(ValueError):
                team_scope(value)

    def test_initializer_rejects_broker_drift(self):
        services = render()["services"]
        services[PROCESSOR]["environment"]["KAFKA_HOSTS"] = "broker.invalid:9092"
        with self.assertRaisesRegex(ValueError, "agree"):
            initialize_cohort_inputs([], services)


def metadata(*names):
    return json.dumps(
        [{"name": n, "partitions": 3 if n == SEED_INPUTS[1] else PARTITIONS, "replicas": 3} for n in ("events", *names)]
    )


SETTINGS = f"cleanup.policy   delete  DEFAULT\nretention.ms   {RETENTION_MS}   DYNAMIC_TOPIC_CONFIG\nretention.bytes  -1 DEFAULT"


class TestCohortInputs(unittest.TestCase):
    def test_creates_missing_topics_and_checks_their_final_settings(self):
        rpk = Mock(side_effect=[metadata(INPUTS[0]), SETTINGS, "OK", metadata(*INPUTS), *([SETTINGS] * 4)])
        ensure_inputs(rpk, create=True)
        self.assertEqual(
            rpk.call_args_list[2].args,
            (
                "topic",
                "create",
                *INPUTS[1:],
                "-p",
                "64",
                "-r",
                "3",
                "-c",
                "retention.ms=86400000",
                "-c",
                "cleanup.policy=delete",
                "-c",
                "retention.bytes=-1",
            ),
        )
        self.assertEqual(rpk.call_args_list[-1].args, ("topic", "describe", INPUTS[-1], "-c"))

    def test_missing_or_misaligned_topics_are_never_mutated(self):
        for before in (
            "[]",
            metadata(INPUTS[2], INPUTS[2]),
            metadata(INPUTS[2]).replace("64", "12"),
            metadata(INPUTS[2]).replace('"replicas": 3', '"replicas": 1'),
        ):
            with self.subTest(before=before), self.assertRaises(ValueError):
                rpk = Mock(return_value=before)
                ensure_inputs(rpk, create=True)
            self.assertEqual(rpk.call_count, 1)
        with self.assertRaisesRegex(ValueError, "Missing live cohort"):
            rpk = Mock(return_value=metadata())
            ensure_inputs(rpk, create=False)
        self.assertEqual(rpk.call_count, 1)

    def test_seed_topics_get_a_week_of_history_and_stable_marker_partitions(self):
        longer = SETTINGS.replace(str(RETENTION_MS), str(7 * RETENTION_MS))
        rpk = Mock(
            side_effect=[
                metadata(*INPUTS),
                *([SETTINGS] * 4),
                "OK",
                "OK",
                metadata(*INPUTS, *SEED_INPUTS),
                *([SETTINGS] * 4),
                longer,
                longer,
            ]
        )
        ensure_inputs(rpk, create=True, backfill=True)
        self.assertEqual(rpk.call_args_list[5].args[2:7], (SEED_INPUTS[0], "-p", "64", "-r", "3"))
        self.assertEqual(rpk.call_args_list[6].args[2:7], (SEED_INPUTS[1], "-p", "3", "-r", "3"))
        self.assertIn("cleanup.policy=delete", rpk.call_args_list[6].args)
        self.assertIn("retention.ms=604800000", rpk.call_args_list[5].args)
        rpk = Mock(side_effect=[metadata(*INPUTS, *SEED_INPUTS), *([SETTINGS] * 5)])
        with self.assertRaisesRegex(ValueError, "recovery window"):
            ensure_inputs(rpk, create=True, backfill=True)
        self.assertFalse(any(call.args[1] == "create" for call in rpk.call_args_list))

    def test_partial_creation_resumes_at_the_missing_marker_topic(self):
        week = SETTINGS.replace(str(RETENTION_MS), str(7 * RETENTION_MS))
        rpk = Mock(
            side_effect=[
                metadata(*INPUTS, SEED_INPUTS[0]),
                *([SETTINGS] * 4),
                week,
                "OK",
                metadata(*INPUTS, *SEED_INPUTS),
                *([SETTINGS] * 4),
                week,
                week,
            ]
        )
        ensure_inputs(rpk, create=True, backfill=True)
        creates = [call.args for call in rpk.call_args_list if call.args[1] == "create"]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0][2:7], (SEED_INPUTS[1], "-p", "3", "-r", "3"))

    def test_replay_window_cannot_be_truncated(self):
        for settings in (
            "",
            SETTINGS.replace("delete", "compact"),
            SETTINGS.replace("86400000", "3600000"),
            SETTINGS.replace("-1", "512000"),
        ):
            with self.subTest(settings=settings), self.assertRaisesRegex(ValueError, "recovery window"):
                rpk = Mock(side_effect=[metadata(INPUTS[-1]), settings])
                ensure_inputs(rpk, create=True)
            self.assertEqual(rpk.call_count, 2)

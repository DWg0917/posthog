"""Configure live cohort processing on the two private application hosts."""

import re
import json
import subprocess
from collections.abc import Callable
from typing import Any

from tools.self_managed_deploy.data_services import cohort_checkpoint_credentials
from tools.self_managed_deploy.reader import Reader

PROCESSOR = "cohort-stream-processor"
SHUFFLER = "cohort-event-shuffler"
SEEDER = "cohort-seeder"
SEED_INPUTS = ("cohort_stream_seed_events", "cohort_reconcile_markers")
PARTITIONS = 64
INPUTS = ("cohort_stream_events", "person_merge_events", "cohort_merge_state_transfer", "cohort_cascade_events")
RETENTION_MS = 24 * 60 * 60 * 1000
STORE_VOLUME = "cohort-processor-state"


def team_scope(value: Any) -> str:
    if value == "*":
        return "*"
    if (
        not isinstance(value, list)
        or not value
        or not all(type(team) is int and 0 < team < 2**31 for team in value)
        or len(set(value)) != len(value)
    ):
        raise ValueError("Set realtime_cohort_teams to * or a list of distinct positive project IDs.")
    return ",".join(map(str, sorted(value)))


def _reader(binary: str, port: int, env: dict[str, str]) -> dict[str, Any]:
    args = {"BIN": binary}
    check = f"curl -fsS --max-time 3 http://127.0.0.1:{port}/_ready >/dev/null"
    if binary == PROCESSOR:
        args["BUILD_FEATURES"] = f"{PROCESSOR}/self-managed"
        check += ' || test -n "$$(find /tmp/cohort-standby -mmin -1 -print 2>/dev/null)"'
    return {
        "build": {"args": args},
        "environment": {**env, "BIND_HOST": "127.0.0.1", "BIND_PORT": str(port)},
        "restart": "unless-stopped",
        "init": True,
        "security_opt": ["no-new-privileges"],
        "cap_drop": ["ALL"],
        "stop_grace_period": "125s",
        "healthcheck": {
            "test": ["CMD-SHELL", check],
            "interval": "10s",
            "timeout": "5s",
            "start_period": "120s",
            "retries": 6,
        },
    }


def configure_realtime_cohorts(rendered: dict[str, Any], endpoints: dict[str, Any], node: str) -> None:
    mode = endpoints.get("realtime_cohort_mode", "stream")
    if mode not in ("stream", "backfill", "serve") or (mode != "stream" and "realtime_cohort_teams" not in endpoints):
        raise ValueError(
            "Set realtime_cohort_teams before selecting stream, backfill or serve as realtime_cohort_mode."
        )
    if "realtime_cohort_teams" not in endpoints:
        return
    teams = team_scope(endpoints["realtime_cohort_teams"])
    services = rendered["services"]
    if (
        endpoints.get("dedicated_cohort_database") is not True
        or not {"web", "worker", "plugins", "feature-flags", "personhog-publisher", "seaweedfs-router", "kafka-init"}
        <= services.keys()
    ):
        raise ValueError("Live cohorts require the full application stack and dedicated membership database.")
    if {PROCESSOR, SHUFFLER, SEEDER} & services.keys():
        raise ValueError("Another cohort processor is already configured.")
    storage = cohort_checkpoint_credentials(endpoints)
    common = {
        "REALTIME_COHORT_TEAM_ALLOWLIST": teams,
        "DATABASE_URL": str(endpoints["postgres_url"]),
        "KAFKA_HOSTS": str(endpoints["kafka_hosts"]),
        "KAFKA_PRODUCER_PARTITIONER": "murmur2_random",
        "MIN_PG_CONNECTIONS": "1",
        "MAX_PG_CONNECTIONS": "6",
    }
    services[SHUFFLER] = _reader(
        SHUFFLER,
        3322,
        {
            **common,
            "KAFKA_CONSUMER_OFFSET_RESET": "earliest",
            "OUTPUT_TOPIC": INPUTS[0],
            "TEAM_INDEX_REFRESH_SECS": "10",
            "TEAM_INDEX_REFRESH_JITTER_SECS": "2",
        },
    )
    processor = _reader(
        PROCESSOR,
        3323,
        {
            **common,
            "POD_NAME": "cohort-stream-processor-0",
            "COHORT_HOST_ID": node,
            "FILTER_CATALOG_REFRESH_SECS": "10",
            "FILTER_CATALOG_REFRESH_JITTER_SECS": "2",
            "COHORT_POD_COUNT": "1",
            "COHORT_PARTITION_COUNT": str(PARTITIONS),
            "ETCD_ENDPOINTS": str(endpoints["etcd_endpoints"]),
            "TOKIO_WORKER_THREADS": "4",
            "COHORT_MAX_BACKGROUND_JOBS": "3",
            "COHORT_CASCADE_ENABLED": "true",
            "COHORT_REGISTER_TRANSFER_ENABLED": "true",
            "COHORT_MEMBERSHIP_CHANGED_TOPIC": "cohort_membership_changed",
            "COHORT_SEED_CONSUMER_ENABLED": "false",
            "DURABLE_RESTORE_ENABLED": "true",
            "WIPE_STORE_ON_START": "false",
            "COHORT_WIPE_ON_SCHEMA_MISMATCH": "false",
            "STORE_PATH": "/var/lib/posthog-cohorts/slots",
            "CHECKPOINT_ENABLED": "true",
            "CHECKPOINT_INTERVAL_MS": "60000",
            "CHECKPOINT_S3_UPLOAD_INTERVAL_MS": "60000",
            "CHECKPOINT_LOCAL_DIR": "/var/lib/posthog-cohorts/checkpoints",
            "CHECKPOINT_FULL_UPLOAD_INTERVAL_SECS": "86400",
            "CHECKPOINT_IMPORT_WINDOW_HOURS": "6",
            "CHECKPOINT_S3_REGION": str(endpoints["object_storage_region"]),
            "CHECKPOINT_S3_BUCKET": "posthog-cohorts",
            "CHECKPOINT_S3_PREFIX": "events",
            "CHECKPOINT_S3_ENDPOINT": "http://seaweedfs-router:8333",
            "CHECKPOINT_S3_FORCE_PATH_STYLE": "true",
            "CHECKPOINT_S3_ACCESS_KEY_ID": storage["COHORT_CHECKPOINT_ACCESS_KEY_ID"],
            "CHECKPOINT_S3_SECRET_ACCESS_KEY": storage["COHORT_CHECKPOINT_SECRET_ACCESS_KEY"],
        },
    )
    processor["depends_on"] = {"seaweedfs-router": {"condition": "service_healthy"}}
    rendered.setdefault("volumes", {})[STORE_VOLUME] = {}
    processor["volumes"] = [{"type": "volume", "source": STORE_VOLUME, "target": "/var/lib/posthog-cohorts"}]
    services[PROCESSOR] = processor
    services["personhog-publisher"].setdefault("environment", {}).update(
        PERSON_MERGE_EVENTS_ENABLED="true",
        PERSON_MERGE_EVENTS_TEAM_ALLOWLIST=teams,
        PERSON_MERGE_EVENTS_TOPIC="person_merge_events",
    )

    if mode != "stream":
        if endpoints.get("cohort_register_verified") is not True:
            raise ValueError(
                "Verify the processor register and existing backfill runs before setting cohort_register_verified."
            )
        processor["environment"].update(
            COHORT_SEED_CONSUMER_ENABLED="true",
            COHORT_SEED_RECONCILE_ENABLED="true",
            COHORT_SEED_PERSON_APPLY_ENABLED="true",
            COHORT_STREAM_SEED_EVENTS_TOPIC=SEED_INPUTS[0],
            COHORT_RECONCILE_MARKERS_TOPIC=SEED_INPUTS[1],
            COHORT_SEED_DISK_PAUSE_PCT="80",
            COHORT_SEED_DISK_RESUME_PCT="70",
            COHORT_PERSON_RECORD_TTL_DAYS="0",
        )
        services[SEEDER] = _reader(
            SEEDER,
            3324,
            {
                **common,
                "COHORT_PARTITION_COUNT": str(PARTITIONS),
                "COHORT_STREAM_SEED_EVENTS_TOPIC": SEED_INPUTS[0],
                "COHORT_RECONCILE_MARKERS_TOPIC": SEED_INPUTS[1],
                "SEEDER_RUN_POLL_SECS": "5",
                "SEEDER_LIVE_TRACKING_LAG_SECS": "60",
                "SEEDER_SCAN_SHADOW_COMPARE": "false",
                "SEEDER_CH_MAX_THREADS": "2",
                "SEEDER_CH_MAX_MEMORY_USAGE": "1073741824",
                "SEEDER_CH_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY": "268435456",
                "SEEDER_CH_MAX_BYTES_BEFORE_EXTERNAL_SORT": "268435456",
                "SEEDER_CH_MAX_BYTES_IN_SET": "268435456",
                "SEEDER_RECONCILE_MAX_CONCURRENT_DISPATCHES": "1",
                "SEEDER_PERSON_SEEDS_ENABLED": "true",
                "SEEDER_PERSON_RECONCILE_DISPATCH_ENABLED": "true",
                "SEEDER_RECONCILE_OBSERVER_ENABLED": "true",
                "SEEDER_RECONCILE_AUTO_DISPATCH_ENABLED": "true",
                "SEEDER_CONFIRM_REGISTER_BACKFILLED": "true",
                "CLICKHOUSE_HOST": "clickhouse-router",
                "CLICKHOUSE_DATABASE": "posthog",
                "TOKIO_WORKER_THREADS": "2",
            },
        )
        services["plugins"]["environment"]["COHORT_MEMBERSHIP_SWEEP_ENABLED"] = "true"
        services["feature-flags"].setdefault("environment", {})["REALTIME_COHORT_MEMBERSHIP_STAMP_POLICY"] = (
            "events_or_calculation_stamp"
        )
        if not Reader.COHORTS.password(endpoints):
            raise ValueError("Missing a private ClickHouse account for the cohort seeder.")

    if any(name in (endpoints.get("service_environment_overrides") or {}) for name in (PROCESSOR, SHUFFLER, SEEDER)):
        raise ValueError("Configure live cohort workers through realtime_cohort_teams.")


def configure_cohort_serving(services: dict[str, Any], endpoints: dict[str, Any]) -> None:
    if endpoints.get("realtime_cohort_mode") != "serve":
        return
    teams = team_scope(endpoints["realtime_cohort_teams"])
    budget = endpoints.get("cohort_person_seed_budget_bytes")
    if type(budget) is not int or not 0 < budget < 2**63:
        raise ValueError("Set cohort_person_seed_budget_bytes to the verified per-run Kafka byte budget.")
    for name in ("web", "worker", "celery-beat", "temporal-django-worker", "migrator"):
        if name not in services:
            continue
        env = services[name].setdefault("environment", {})
        env.update(
            REALTIME_COHORT_TEAM_ALLOWLIST=teams,
            COHORT_BACKFILL_TRIGGER_TEAM_ALLOWLIST=teams,
            BEHAVIORAL_BACKFILL_MERGE_GATE_ATTESTED="true",
            BEHAVIORAL_BACKFILL_DURABILITY_ATTESTED="true",
            BEHAVIORAL_BACKFILL_PERSON_TTL_ATTESTED="true",
            BEHAVIORAL_BACKFILL_PERSON_SIZING_ATTESTED="true",
            BEHAVIORAL_BACKFILL_PERSON_TOPIC_BYTES_BUDGET=str(budget),
            BEHAVIORAL_BACKFILL_PERSON_READINESS_ENABLED="true",
            BEHAVIORAL_BACKFILL_FINALIZER_ENABLED="true",
        )
        for key in ("PERSISTED_FEATURE_FLAGS", "POSTHOG_FEATURE_FLAGS_FORCE_ENABLED"):
            existing = {value.strip() for value in env.get(key, "").split(",") if value.strip()}
            env[key] = ",".join(sorted(existing | {"realtime-cohort-flag-targeting"}))
    services["feature-flags"]["environment"]["REALTIME_COHORT_EVALUATION_TEAM_IDS"] = teams


def ensure_inputs(rpk: Callable[..., str], *, create: bool, backfill: bool = False, replicas: int = 3) -> None:
    if replicas not in (1, 3):
        raise ValueError("Expected 1 or 3 copies for cohort inputs.")
    layout = dict.fromkeys(INPUTS, (RETENTION_MS, PARTITIONS))
    if backfill:
        layout[SEED_INPUTS[0]] = (7 * RETENTION_MS, PARTITIONS)
        # The marker key carries the worker partition. The watcher snapshots the topic's own
        # partitions once per run, so keep that smaller topology stable across deployments.
        layout[SEED_INPUTS[1]] = (7 * RETENTION_MS, 3)

    def inspect() -> list[str]:
        topics = json.loads(rpk("topic", "list", "--format", "json"))
        if not topics or len({t["name"] for t in topics}) != len(topics):
            raise ValueError("Missing or ambiguous Kafka topic metadata.")
        missing = []
        for name, (minimum, partitions) in layout.items():
            topic = next((row for row in topics if row["name"] == name), None)
            if topic is None:
                missing.append(name)
                continue
            if (topic["partitions"], topic["replicas"]) != (partitions, replicas):
                raise ValueError(
                    f"Expected {partitions} partitions and {replicas} replicas for {name}. Keep existing partition keys unchanged."
                )
            settings = rpk("topic", "describe", name, "-c")
            values = dict(re.findall(r"(?m)^([a-z.]+)[ \t]+(\S+)", settings))
            if (
                values.get("cleanup.policy") != "delete"
                or int(values.get("retention.ms", "0")) < minimum
                or values.get("retention.bytes") != "-1"
            ):
                raise ValueError(
                    f"Check the recovery window for {name}. Allow at least {minimum // 3600000} hours of replay without a byte cap."
                )
        return missing

    missing = inspect()
    if missing and create:
        for duration, partitions in dict.fromkeys(layout[name] for name in missing):
            rpk(
                "topic",
                "create",
                *(name for name in missing if layout[name] == (duration, partitions)),
                "-p",
                str(partitions),
                "-r",
                str(replicas),
                "-c",
                f"retention.ms={duration}",
                "-c",
                "cleanup.policy=delete",
                "-c",
                "retention.bytes=-1",
            )
        missing = inspect()
    if missing:
        raise ValueError("Missing live cohort topics " + ", ".join(missing))


def initialize_cohort_inputs(compose: list[str], services: dict) -> None:
    if PROCESSOR not in services:
        return
    env = services[PROCESSOR]["environment"]
    brokers = services["kafka-init"]["environment"]["KAFKA_HOSTS"]
    if env["KAFKA_HOSTS"] != brokers or env["COHORT_PARTITION_COUNT"] != str(PARTITIONS):
        raise ValueError("The cohort processor and Kafka initializer must agree on brokers and partitions.")

    def rpk(*args: str) -> str:
        command = [
            *compose,
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--pull",
            "never",
            "--entrypoint",
            "rpk",
            "kafka-init",
            "-X",
            f"brokers={brokers}",
            *args,
        ]
        return subprocess.run(command, check=True, text=True, stdout=subprocess.PIPE, timeout=90).stdout

    replicas = int(services["kafka-init"]["environment"].get("KAFKA_TOPIC_REPLICATION_FACTOR", "3"))
    ensure_inputs(rpk, create=True, backfill=SEEDER in services, replicas=replicas)

"""Run only the probes owned by a compact data role."""

import json
import shutil
from collections.abc import Callable

from tools.self_managed_deploy.cluster_health import CACHES, STORAGE_RULES, ClusterChecks, Metrics, cache_node_ready
from tools.self_managed_deploy.cohort_health import check_backfills, cohort_offsets, cohort_owner
from tools.self_managed_deploy.compact import INFRA_SERVICES, CompactLayout, check_storage_mounts, kafka_service
from tools.self_managed_deploy.reader import Reader, expected_reader_hosts


def data_disk(compose: dict, role: str, layout: CompactLayout) -> Metrics:
    check_storage_mounts(compose, require_all=True)
    disk = shutil.disk_usage(layout.roots[role])
    used = 100 - disk.free * 100 // disk.total
    return {"ok": int(used < 95), "used_percent": used, "free_bytes": disk.free, "total_bytes": disk.total}


class CompactChecks(ClusterChecks):
    app_groups = (
        *ClusterChecks.app_groups,
        "clickhouse-ingestion",
        "clickhouse-ingestion-historical",
        "clickhouse-ingestion-overflow",
    )
    clickhouse_groups = (*ClusterChecks.clickhouse_groups, "clickhouse_events_json_recent")

    storage_copies = 1
    dedicated_kafka = True

    def __init__(self, compose: list[str], services: dict, configs: dict, role: str, layout: CompactLayout):
        self.compose = compose
        self.suffix = ""
        self.role = role
        self.hosts = (layout.infra,)
        self.coordination = tuple(n["address"] for n in layout.coordination)
        self.clickhouse_copies = len(layout.shards[0])
        self.expected_clickhouse = {
            (f"{i:02}", node["name"]) for i, group in enumerate(layout.shards, 1) for node in group
        }
        self.consumer_hosts = len(self.expected_clickhouse)
        self.expected_event_partitions = layout.partitions
        self.brokers = layout.endpoints["kafka_hosts"]
        self.replication = layout.brokers
        self.reader_hosts = set()
        self.cohort_hosts = set()
        self.cohorts_enabled = False
        self.client = "seaweedfs" if role == "infra" else "kafka-client"
        if role == "clickhouse":
            if (
                set(services) != {"clickhouse", "clickhouse-stage-router"}
                or services["clickhouse"]["environment"]["KAFKA_HOSTS"] != self.brokers
            ):
                raise ValueError("Check the dedicated ClickHouse manifest.")
            self.reader_hosts = expected_reader_hosts(services["clickhouse"], configs)
            self.cohort_hosts = expected_reader_hosts(services["clickhouse"], configs, Reader.COHORTS)
            return
        if role not in ("kafka", "infra"):
            raise ValueError("Run cluster-check on a data host.")
        anchor = "kafka-client" if role == "kafka" else "postgresql"
        mode = services[anchor]["labels"]["io.posthog.compact.cohorts"]
        if mode not in ("stream", "backfill", "off"):
            raise ValueError("Unknown cohort policy.")
        self.cohorts_enabled = mode != "off"
        if mode == "backfill":
            self.cohort_hosts = set(layout.apps.values())
        if role == "kafka":
            expected = {
                kafka_service(kind, node["id"]) for node in layout.kafka_nodes for kind in ("controller", "broker")
            }
            if set(services) != expected | {"kafka-client"}:
                raise ValueError("Expected all Kafka processes.")
            self.controller = services["kafka-controller"]["environment"]
            return
        if set(services) != set(INFRA_SERVICES):
            raise ValueError("Expected all infrastructure services.")
        self.storage_ttls = dict(STORAGE_RULES)
        storage = services["seaweedfs"]["environment"]
        if self.cohorts_enabled != bool(storage.get("COHORT_CHECKPOINT_ACCESS_KEY_ID")):
            raise ValueError("Check the cohort checkpoint bucket and processor configuration.")
        if storage.get("POSTHOG_WEED_REPLICATION") != "000" or any(
            services[n]["environment"]["REDIS_NODE_ADDRESS"] != layout.infra for n in CACHES
        ):
            raise ValueError("Check standalone caches and object placement.")
        if self.cohorts_enabled:
            self.storage_ttls["/buckets/posthog-cohorts/"] = "4d"
        if storage.get("EMAIL_ATTACHMENT_ACCESS_KEY_ID"):
            self.storage_ttls["/buckets/posthog-files/email-attachments/"] = "37d"

    def patroni(self) -> Metrics:
        members = json.loads(self.execute("postgresql", "patronictl", "-c", "/etc/patroni.yml", "list", "-f", "json"))
        healthy = (
            len(members) == 1
            and members[0]["Host"] == self.hosts[0] + ":5433"
            and members[0]["Role"] == "Leader"
            and members[0]["State"] == "running"
            and int(members[0]["TL"]) >= 1
        )
        return {"ok": int(healthy), "leaders": int(healthy), "streaming": 0, "synchronous": 0}

    def cache(self, name: str) -> Metrics:
        info = self.execute(
            name,
            "sh",
            "-ec",
            'export REDISCLI_AUTH="$REDIS_PASSWORD" VALKEYCLI_AUTH="$REDIS_PASSWORD"\nexec "$REDIS_CLI_BIN" --raw -h "$REDIS_NODE_ADDRESS" -p "$REDIS_PORT" INFO all',
        )
        return {"ok": int(cache_node_ready(info, replica_of=None, standalone=True))}

    def collect(self) -> dict[str, Metrics]:
        probes: dict[str, Callable[[], Metrics]]
        if self.role == "clickhouse":
            probes = {"clickhouse": self.clickhouse}
        elif self.role == "kafka":
            probes = {"kafka": self.kafka, "consumers": self.consumers}
            if self.cohorts_enabled:
                probes["realtime_cohorts"] = lambda: cohort_offsets(
                    self.execute,
                    self.brokers,
                    backfill=bool(self.cohort_hosts),
                    client=self.client,
                    replicas=self.replication,
                )
        else:
            probes = {
                "postgresql": self.patroni,
                "etcd": self.etcd,
                "zookeeper": self.zookeeper,
                "temporal": self.temporal,
                "seaweedfs": self.seaweedfs,
                "personhog": self.personhog,
                **{name.replace("-", "_"): (lambda cache=name: self.cache(cache)) for name in CACHES},
            }
            if self.cohorts_enabled:
                probes["realtime_cohorts"] = lambda: cohort_owner(self.execute)
            if self.cohort_hosts:
                probes["cohort_backfills"] = lambda: check_backfills(self.execute)
        return self.run_probes(probes)

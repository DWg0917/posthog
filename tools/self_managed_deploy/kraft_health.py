"""Verify the isolated Kafka controllers and the actual in-sync set on each partition."""

import re
import json
import time
from collections.abc import Callable


def _quorum(report: str, expected: dict[int, str], now_ms: int) -> dict[str, int]:
    lines = report.strip().splitlines()
    fields = lines[0].split()
    voters: dict[int, str] = {}
    leaders = 0
    stale = 0
    max_lag = 0
    for line in lines[1:]:
        row = dict(zip(fields, line.split(), strict=True))
        if row["Status"] == "Observer":
            continue
        number = int(row["NodeId"])
        if number in voters or row["Status"] not in {"Leader", "Follower"}:
            raise ValueError("Unexpected Kafka metadata voter.")
        voters[number] = row["DirectoryId"]
        leaders += row["Status"] == "Leader"
        max_lag = max(max_lag, int(row["Lag"]))
        stale += not -5000 <= now_ms - int(row["LastCaughtUpTimestamp"]) <= 30000
    return {
        "controllers": len(voters),
        "controller_leaders": leaders,
        "controller_identity_errors": int(voters != expected or len(voters) not in (1, 3)),
        "stale_controllers": stale,
        "controller_max_lag": max_lag,
    }


def _partitions(
    report: str, brokers: set[int], *, required_isr: set[int] | None = None
) -> tuple[dict[str, int], dict[str, int]]:
    counts: dict[str, int] = {}
    seen: set[tuple[str, int]] = set()
    leaderless = under = unsafe = 0
    invalid: set[str] = set()
    for line in report.splitlines():
        if not line.strip():
            continue
        fields = dict(part.strip().split(":", 1) for part in line.split("\t") if part.strip())
        fields = {k: v.strip() for k, v in fields.items()}
        topic = fields["Topic"]
        if "PartitionCount" in fields:
            if topic in counts or int(fields["PartitionCount"]) < 1:
                raise ValueError("Missing or duplicate Kafka topic metadata.")
            counts[topic] = int(fields["PartitionCount"])
            if fields["ReplicationFactor"] != str(len(brokers)):
                invalid.add(topic)
            settings = fields["Configs"].split(",")
            if (
                f"min.insync.replicas={min(len(brokers), 2)}" not in settings
                or "unclean.leader.election.enable=true" in settings
            ):
                unsafe += 1
            continue
        key = (topic, int(fields["Partition"]))
        if key in seen or not 0 <= key[1] < counts[topic]:
            raise ValueError("Unexpected Kafka partition.")
        seen.add(key)
        assigned = {int(item) for item in fields["Replicas"].split(",") if item}
        synced = {int(item) for item in fields["Isr"].split(",") if item}
        if required_isr is not None and synced != required_isr:
            raise ValueError("The in-sync replicas differ from the surviving brokers.")
        if len(assigned) not in (1, 3) or assigned != brokers:
            invalid.add(topic)
        leaderless += not fields["Leader"].isdigit() or int(fields["Leader"]) not in synced
        under += assigned != synced
    if len(seen) != sum(counts.values()):
        raise ValueError("Incomplete Kafka partition list.")
    return counts, {
        "partitions": len(seen),
        "non_triplicated_topics": len(invalid),
        "leaderless": leaderless,
        "under_replicated": under,
        "unsafe_topics": unsafe,
    }


def kraft_health(
    execute: Callable[..., str], brokers: str, controller: dict[str, str], *, dedicated: bool = False
) -> tuple[dict[str, int], dict[str, int]]:
    expected_voters = {}
    expected_brokers = {}
    for voter in controller["INITIAL_CONTROLLERS"].split(","):
        node, address = voter.split("@")
        host, port, directory = address.split(":")
        index = int(node) - 1000
        expected_port = 9091 + 2 * index if dedicated else 9093
        if (
            index not in (1, 2, 3)
            or int(node) in expected_voters
            or port != str(expected_port)
            or not re.fullmatch(r"[A-Za-z0-9_-]{22}", directory)
        ):
            raise ValueError("Invalid controller bootstrap configuration.")
        expected_voters[int(node)] = directory
        expected_brokers[index] = f"{host}:{expected_port - 1}"
    if (
        len(expected_voters) not in ((1, 3) if dedicated else (3,))
        or set(expected_brokers) != set(range(1, len(expected_brokers) + 1))
        or len(set(expected_voters.values())) != len(expected_voters)
        or set(expected_brokers.values()) != set(brokers.split(","))
    ):
        raise ValueError("Kafka data hosts must match the metadata quorum.")

    info = json.loads(
        execute("kafka-client", "rpk", "-X", "brokers=" + brokers, "cluster", "info", "-b", "--format", "json")
    )
    actual = {entry["id"]: f"{entry['host']}:{entry['port']}" for entry in info["brokers"]}
    quorum = _quorum(
        execute(
            "kafka-broker",
            "/opt/kafka/bin/kafka-metadata-quorum.sh",
            "--bootstrap-server",
            brokers,
            "describe",
            "--replication",
        ),
        expected_voters,
        int(time.time() * 1000),
    )
    counts, partitions = _partitions(
        execute("kafka-broker", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", brokers, "--describe"),
        set(expected_brokers),
    )
    identities = (
        info["cluster_name"] == controller["CLUSTER_ID"]
        and len(info["brokers"]) == len(expected_brokers)
        and actual == expected_brokers
    )
    ok = (
        identities
        and counts
        and quorum["controller_leaders"] == 1
        and not quorum["controller_identity_errors"]
        and not quorum["stale_controllers"]
        and not partitions["non_triplicated_topics"]
        and not partitions["leaderless"]
        and not partitions["under_replicated"]
        and not partitions["unsafe_topics"]
    )
    return counts, {
        "ok": int(bool(ok)),
        "brokers": len(actual),
        "broker_identity_errors": int(not identities),
        "topics": len(counts),
        **quorum,
        **partitions,
    }

"""Keep the PersonHog changelog consistent with Kafka when bootstrapping or upgrading."""

import re
import sys
import json
import base64
import subprocess

from tools.self_managed_deploy.compact import LAYOUT_LABEL

KEY = "/personhog/config/changelog"
BOOTSTRAP = {
    "topic": "personhog_updates",
    "partitions": 1,
    "epoch": 1,
    "writer_group": "personhog-writer",
    "retire_groups": ["personhog-changelog-relay"],
    "draining": [],
}


def generations(config: dict) -> dict[str, int]:
    if (
        not isinstance(config, dict)
        or config.get("writer_group") != BOOTSTRAP["writer_group"]
        or config.get("retire_groups") != BOOTSTRAP["retire_groups"]
        or not isinstance(config.get("draining"), list)
    ):
        raise ValueError("Check the PersonHog writer and relay groups and draining generations.")
    topics = {}
    epochs = set()
    for generation in [config, *config["draining"]]:
        if not isinstance(generation, dict) or generation.get("cluster") is not None:
            raise ValueError("Only local Kafka generations can be verified by this deployment.")
        name = generation.get("topic")
        partitions = generation.get("partitions")
        epoch = generation.get("epoch")
        if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9._-]{0,248}", name):
            raise ValueError("Invalid PersonHog topic name.")
        if type(partitions) is not int or not 1 <= partitions <= 2**31 - 1:
            raise ValueError("Expected a positive PersonHog partition count.")
        if type(epoch) is not int or not 1 <= epoch <= 2**64 - 1 or epoch > config["epoch"]:
            raise ValueError("Invalid PersonHog epoch.")
        if name in topics or epoch in epochs:
            raise ValueError("PersonHog generations need distinct topics and epochs.")
        topics[name] = partitions
        epochs.add(epoch)
    return topics


def initial_changelog(service: dict) -> str:
    entrypoint = service.get("entrypoint", [])
    if len(entrypoint) != 3 or entrypoint[0] != "etcdctl" or entrypoint[-1] != "txn":
        raise ValueError("Render app-1 again to use conditional PersonHog initialization.")
    raw = service.get("environment", {}).get("PERSONHOG_INITIAL_CHANGELOG", "")
    try:
        initial = json.loads(raw)
    except (TypeError, ValueError) as error:
        raise ValueError("Expected the initial PersonHog changelog configuration.") from error
    generations(initial)
    if initial != BOOTSTRAP:
        raise ValueError("Expected the initial one-partition PersonHog topic.")
    value = json.dumps(BOOTSTRAP, separators=(",", ":"))
    return f'version("{KEY}") = "0"\n\nput {KEY} {value}\n\nget {KEY}\n\n'


def read_changelog(run: list[str], endpoints: str) -> dict | None:
    response = subprocess.run(
        [*run, "--entrypoint", "etcdctl", "personhog-etcd-init", endpoints, "get", KEY, "--write-out=json"],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
        timeout=90,
    )
    document = json.loads(response.stdout)
    if not isinstance(document, dict) or not document.get("header"):
        raise ValueError("No etcd response header. Check the configured endpoints.")
    entries = document.get("kvs", [])
    if not entries and document.get("count", 0) == 0:
        return None
    if len(entries) != 1 or base64.b64decode(entries[0]["key"], validate=True) != KEY.encode():
        raise ValueError("Unexpected etcd response for the PersonHog changelog.")
    config = json.loads(base64.b64decode(entries[0].get("value", ""), validate=True))
    generations(config)
    return config


def verify_topics(run: list[str], brokers: str, config: dict, replicas: int = 3) -> None:
    rpk = [*run, "--entrypoint", "rpk", "kafka-init", "-X", f"brokers={brokers}", "topic"]
    topics = json.loads(
        subprocess.run(
            [*rpk, "list", "--format", "json"], text=True, stdout=subprocess.PIPE, check=True, timeout=90
        ).stdout
    )
    layout = {row["name"]: (row["partitions"], row["replicas"]) for row in topics}
    for name, count in generations(config).items():
        if layout.get(name) != (count, replicas):
            raise ValueError(
                f"Expected {name} to exist with {count} partitions and {replicas} replicas. Check the current generation before migrating."
            )
        settings = subprocess.run(
            [*rpk, "describe", name, "-c"], text=True, stdout=subprocess.PIPE, check=True, timeout=90
        ).stdout
        if not re.search(r"(?m)^cleanup\.policy[ \t]+compact(?:[ \t]|$)", settings):
            raise ValueError(f"Expected cleanup.policy=compact on {name}. Check the current topic before migrating.")


def initialize_kafka(compose: list[str], services: dict) -> None:
    service = services["personhog-etcd-init"]
    seed = initial_changelog(service)
    endpoints = service["entrypoint"][1]
    environment = services["kafka-init"].get("environment", {})
    brokers = environment.get("KAFKA_HOSTS")
    compact = services["kafka-init"].get("labels", {}).get(LAYOUT_LABEL) == "app"
    replicas = 1 if compact and brokers and "," not in brokers else 3
    if not brokers or environment.get("KAFKA_TOPIC_REPLICATION_FACTOR") != str(replicas):
        raise ValueError("Expected replicated Kafka topics on the configured brokers.")
    run = [*compose, "run", "--rm", "--no-deps", "-T"]
    current = read_changelog(run, endpoints)
    if current is not None:
        verify_topics(run, brokers, current, replicas)
    skip = ["-e", "PERSONHOG_SKIP_BOOTSTRAP=1"] if current is not None else []
    subprocess.run([*run, *skip, "kafka-init"], check=True, timeout=600)
    if current is None:
        verify_topics(run, brokers, BOOTSTRAP, replicas)
        subprocess.run(
            [*run, "personhog-etcd-init"], check=True, stdout=subprocess.PIPE, input=seed, text=True, timeout=90
        )
    final = read_changelog(run, endpoints)
    if final is None:
        raise ValueError("PersonHog has no changelog after initialization.")
    if final != current:
        verify_topics(run, brokers, final, replicas)
    sys.stdout.write(
        f"Verified the PersonHog changelog at epoch {final['epoch']} with {len(final['draining'])} draining generations.\n"
    )

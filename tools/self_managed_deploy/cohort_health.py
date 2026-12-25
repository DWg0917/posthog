"""Check lease ownership and all manually assigned Kafka positions without joining any group."""

import re
import json
import base64
from collections.abc import Callable
from uuid import UUID

from tools.self_managed_deploy.realtime_cohorts import INPUTS, PARTITIONS, SEED_INPUTS, ensure_inputs

PREFIX = "/posthog/self-managed/cohorts/"
GROUP_TOPICS = {
    "cohort-stream-processor": INPUTS[0],
    "cohort-stream-merges": INPUTS[1],
    "cohort-stream-merge-apply": INPUTS[2],
    "cohort-stream-cascade": INPUTS[3],
}


def owner_node(payload: str) -> int:
    rows = json.loads(payload)["kvs"]
    records = {base64.b64decode(row["key"], validate=True).decode(): row for row in rows}
    if len(records) != len(rows):
        raise ValueError("Duplicate coordinator record")
    owner = records[PREFIX + "owner"]
    store = records[PREFIX + "store"]
    if not int(owner.get("lease", 0)) or int(store.get("lease", 0)):
        raise ValueError("Expected a leased processor and persistent store identity")
    if not UUID(bytes=base64.b64decode(store["value"], validate=True)).int:
        raise ValueError("Invalid cohort store identity")
    node, separator, identity = base64.b64decode(owner["value"], validate=True).decode().partition("/")
    if node not in ("app-1", "app-2") or not separator or not UUID(identity).int:
        raise ValueError("Unrecognized cohort owner")
    return int(node[-1])


def input_positions(output: str, topics: dict[str, str]) -> dict[str, int]:
    positions: dict[str, int] = {}
    seen: set[str] = set()
    for block in re.split(r"(?m)^GROUP\s+", output)[1:]:
        name = block.splitlines()[0].strip()
        if name not in topics or name in seen:
            raise ValueError("Unexpected cohort input group")
        seen.add(name)
        header = dict(re.findall(r"(?m)^(STATE|MEMBERS|TOTAL-LAG)\s+(\S+)", block))
        # The processor assigns the split itself. A group member here would compete for ownership.
        if header.get("STATE") != "Empty" or header.get("MEMBERS") != "0":
            raise ValueError("Cohort group has another consumer")
        partitions = set()
        total = 0
        for row in block.splitlines():
            fields = row.split()
            if not fields or fields[0] != topics[name]:
                continue
            if len(fields) < 6:
                raise ValueError("Incomplete cohort offset row")
            part, current, low, high = map(int, fields[1:5])
            if part in partitions or not 0 <= low <= current <= high:
                raise ValueError("Repeated or expired cohort offset")
            partitions.add(part)
            total += high - current
        if partitions != set(range(PARTITIONS)) or total != int(header["TOTAL-LAG"]):
            raise ValueError("Incomplete cohort offset coverage")
        positions[name.replace("-", "_") + "_lag"] = total
    if seen != topics.keys():
        raise ValueError("Missing cohort input group")
    return positions


_RECONCILIATION_QUERY = """
WITH reconciling AS (
    SELECT r.id, r.reconcile_observed_at IS NULL AS pending,
           bool_or(c.superseded_at IS NOT NULL AND strpos(c.error, '(partial_coverage)') > 0) AS gap
    FROM cohort_backfill_runs AS r
    LEFT JOIN cohort_backfill_run_cohorts AS c ON c.team_id = r.team_id AND c.run_id = r.id
    WHERE r.status = 'reconciling'
    GROUP BY r.id
), trailing_runs AS (
    SELECT EXISTS (
        SELECT 1 FROM cohort_backfill_chunks AS c
        WHERE c.team_id = r.team_id AND c.run_id = r.id
          AND c.claimable_after <= now() AND c.status <> 'confirmed'
    ) AS due
    FROM cohort_backfill_runs AS r WHERE r.status = 'trailing'
)
SELECT count(*), count(*) FILTER (WHERE pending), count(*) FILTER (WHERE gap),
       (SELECT count(*) FROM cohort_backfill_runs WHERE status = 'blocked'),
       (SELECT count(*) FROM trailing_runs), (SELECT count(*) FROM trailing_runs WHERE due)
FROM reconciling
"""


def check_backfills(execute: Callable[..., str]) -> dict[str, int]:
    output = execute(
        "postgresql",
        "sh",
        "-ec",
        """
        export PGPASSWORD="${POSTHOG_APP_PASSWORD:?}" PGCONNECT_TIMEOUT=3
        export PGOPTIONS='-c default_transaction_read_only=on -c statement_timeout=5000 -c lock_timeout=1000'
        exec psql -X -w -qAt -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5433 -U "${POSTHOG_APP_USER:?}" -d posthog -c "$1"
        """,
        "check",
        _RECONCILIATION_QUERY,
    )
    reconciling, pending, gaps, blocked, trailing, due = map(int, output.strip().split("|"))
    if not (0 <= pending <= reconciling and 0 <= gaps <= reconciling and blocked >= 0 and 0 <= due <= trailing):
        raise ValueError("Inconsistent cohort reconciliation counts")
    return {
        "ok": int(gaps == 0 and blocked == 0),
        "blocked": blocked,
        "trailing": trailing,
        "trailing_due": due,
        "reconciling": reconciling,
        "awaiting_observation": pending,
        "partial_coverage": gaps,
    }


def cohort_offsets(
    execute: Callable[..., str], brokers: str, *, backfill: bool, client: str, replicas: int
) -> dict[str, int]:
    def rpk(*args: str) -> str:
        return execute(client, "rpk", "-X", "brokers=" + brokers, *args)

    ensure_inputs(rpk, create=False, backfill=backfill, replicas=replicas)
    topics = GROUP_TOPICS.copy()
    if backfill:
        topics["cohort-stream-seeds"] = SEED_INPUTS[0]
    positions = input_positions(rpk("group", "describe", *topics), topics)
    return {"ok": 1, "assignments": len(topics) * PARTITIONS, **positions}


def cohort_owner(execute: Callable[..., str]) -> dict[str, int]:
    owner = owner_node(
        execute("etcd", "etcdctl", "--endpoints=http://127.0.0.1:2379", "get", PREFIX, "--prefix", "-w", "json")
    )
    return {"ok": 1, "owner": owner}


def check_cohorts(
    execute: Callable[..., str], brokers: str, *, backfill: bool, client: str = "redpanda"
) -> dict[str, int]:
    return {**cohort_offsets(execute, brokers, backfill=backfill, client=client, replicas=3), **cohort_owner(execute)}

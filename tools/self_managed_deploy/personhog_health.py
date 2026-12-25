"""Check PersonHog ownership and registrations at the same etcd revision."""

import json
import base64
from collections.abc import Callable
from dataclasses import dataclass, field


@dataclass(frozen=True)
class PersonHogSession:
    owner: int
    lease: int = field(repr=False)


def read_session(execute: Callable[..., str]) -> PersonHogSession:
    revision = 0

    def read(path: str, names: set[str]) -> dict[str, dict]:
        nonlocal revision
        prefix = f"/personhog/{path}/"
        result = json.loads(
            execute(
                "etcd",
                "etcdctl",
                "--endpoints=http://127.0.0.1:2379",
                "get",
                prefix,
                "--prefix",
                f"--limit={len(names) + 1}",
                f"--rev={revision}",
                "-w",
                "json",
            )
        )
        if not revision:
            revision = int(result["header"]["revision"])
            if revision <= 0:
                raise ValueError("Missing etcd revision for PersonHog.")
        rows = result.get("kvs", [])
        keys = {base64.b64decode(row["key"], validate=True).decode(): row for row in rows}
        if result.get("more") or len(rows) != len(names) or set(keys) != {prefix + name for name in names}:
            raise ValueError(f"Unexpected PersonHog {path}.")
        return {name: keys[prefix + name] for name in names}

    def decode(row: dict) -> dict:
        return json.loads(base64.b64decode(row["value"], validate=True))

    assignment = decode(read("assignments", {"0"})["0"])
    pods = read("pods", {"personhog-leader-app-1", "personhog-leader-app-2"})
    routers = read("routers", {"router-app-1", "router-app-2"})
    for name, row in pods.items():
        pod = decode(row)
        if not int(row.get("lease", 0)) or pod["pod_name"] != name or pod["status"] != "Ready":
            raise ValueError("Expected two ready PersonHog leaders with leases.")
    for name, row in routers.items():
        if not int(row.get("lease", 0)) or decode(row)["router_name"] != name:
            raise ValueError("Expected two registered PersonHog routers with leases.")
    owner = assignment["owner"]
    if assignment["partition"] != 0 or assignment["status"] != "Active" or owner not in pods:
        raise ValueError("Expected one active PersonHog partition on a registered leader.")
    return PersonHogSession(owner=int(owner[-1]), lease=int(pods[owner]["lease"]))

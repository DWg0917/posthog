import json
import hashlib
import ipaddress
from typing import Any

REVISION_LABEL = "io.posthog.config-revision"


def is_application_address(address: object) -> bool:
    if not isinstance(address, str):
        return False
    try:
        ip = ipaddress.IPv4Address(address)
    except ValueError:
        return False
    return any(ip in ipaddress.ip_network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))


def application_addresses(value: Any) -> dict[str, str]:
    if not isinstance(value, dict) or set(value) != {"app-1", "app-2"}:
        raise ValueError("Set app_addresses for app-1 and app-2 to their VPC addresses.")
    if not all(is_application_address(address) for address in value.values()):
        raise ValueError("Use private IPv4 addresses in app_addresses.")
    if len(set(value.values())) != 2:
        raise ValueError("Use distinct app_addresses for both hosts.")
    return dict(value)


def bound_container_logs(compose: dict[str, Any]) -> None:
    for service in compose["services"].values():
        logging = service.setdefault("logging", {"driver": "json-file"})
        if logging.get("driver") == "json-file":
            options = logging.setdefault("options", {})
            options.setdefault("max-size", "10m")
            options.setdefault("max-file", "3")


def pin_inline_configs(compose: dict[str, Any]) -> None:
    # Compose can leave an old inline config mounted when only its content changes.
    definitions = compose.get("configs", {})
    for service in compose["services"].values():
        contents = {}
        for mount in service.get("configs", []):
            name = mount if isinstance(mount, str) else mount["source"]
            config = definitions.get(name, {})
            if "content" in config:
                contents[name] = config["content"]
        if contents:
            digest = hashlib.sha256(json.dumps(contents, sort_keys=True).encode()).hexdigest()
            service.setdefault("labels", {})[REVISION_LABEL] = digest


def definition_entrypoint(address: str, ports: list[int]) -> list[str]:
    host = ipaddress.IPv4Address(address)
    if not ports or any(type(port) is not int or not 1 <= port <= 65535 for port in ports):
        raise ValueError("Check the compact Kafka listener ports.")
    probes = " || ".join(f"timeout 2 bash -c 'exec 3<>/dev/tcp/{host}/{port}' 2>/dev/null" for port in ports)
    return [
        "/bin/bash",
        "-ec",
        f"""trap 'exit 0' TERM INT
until {probes}; do
    echo "Waiting for a Kafka broker before starting property definitions." >&2
    sleep 3
done
exec /usr/local/bin/property-defs-rs "$$@"
""",
        "--",
    ]


def node_postgres_command() -> list[str]:
    # A database outage can terminate a Node.js worker. Compose checks dependencies only on initial startup.
    return [
        "/bin/sh",
        "-ec",
        """trap 'exit 0' TERM INT
until node -e '
    const { Client } = require(require.resolve("pg", { paths: ["./nodejs"] }))
    const client = new Client({ connectionString: process.env.DATABASE_URL, connectionTimeoutMillis: 2000 })
    client.on("error", () => process.exit(1))
    client.connect().then(() => client.end()).catch(() => process.exit(1))
'; do
    echo "Waiting for PostgreSQL before starting the Node.js worker." >&2
    sleep 3
done
exec node nodejs/dist/index.js""",
    ]


def node_healthcheck() -> dict[str, Any]:
    return {
        "test": [
            "CMD",
            "node",
            "-e",
            "fetch('http://127.0.0.1:'+Number(process.env.HTTP_SERVER_PORT||6738)+'/_ready',"
            "{signal:AbortSignal.timeout(3500)}).then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))",
        ],
        "interval": "15s",
        "timeout": "6s",
        "start_period": "90s",
        "retries": 4,
    }


def router_healthcheck(*, port: int = 8404) -> dict:
    return {
        "test": ["CMD", "wget", "-q", "-T", "2", "-O", "/dev/null", f"http://127.0.0.1:{port}/readyz"],
        "interval": "5s",
        "timeout": "3s",
        "start_period": "15s",
        "retries": 5,
    }


def router_readiness(backend: str, *, single_primary: bool = True, port: int = 8404) -> str:
    condition = "eq 1" if single_primary else "gt 0"
    return (
        "frontend readiness\n"
        f"    bind 127.0.0.1:{port}\n"
        "    mode http\n"
        f"    http-request return status 200 if {{ nbsrv({backend}) {condition} }}\n"
        "    http-request return status 503\n\n"
    )


def election_lua(backend: str) -> str:
    # Wait before forwarding the first byte. An established session must never replay writes on the new primary.
    return f"""core.register_action("await-primary", {{"tcp-req"}}, function(txn)
    for _ = 1, 150 do
        if txn.f:nbsrv("{backend}") ~= 0 then return end
        core.msleep(100)
    end
end)
"""


def primary_gate(backend: str, *, wait_for_election: bool = True) -> str:
    if not wait_for_election:
        return (
            f"    tcp-request connection reject unless {{ nbsrv({backend}) eq 1 }}\n    default_backend {backend}\n\n"
        )
    return (
        "    tcp-request inspect-delay 16s\n"
        f"    tcp-request content lua.await-primary if {{ nbsrv({backend}) eq 0 }}\n"
        f"    tcp-request content reject unless {{ nbsrv({backend}) eq 1 }}\n"
        f"    default_backend {backend}\n\n"
    )


def etcd_router(hosts: list[str]) -> str:
    servers = "\n".join(
        f"    server etcd{index} {host}:2379 check inter 1s fastinter 250ms fall 2 rise 2 "
        "init-state fully-down on-marked-down shutdown-sessions"
        for index, host in enumerate(hosts, 1)
    )
    return (
        "global\n    maxconn 2048\n\n"
        "defaults\n    mode tcp\n    timeout connect 1s\n    timeout check 2s\n"
        "    timeout client 1h\n    timeout server 1h\n    retries 2\n    option redispatch 1\n\n"
        f"{router_readiness('etcd_members', single_primary=False)}"
        "frontend etcd_client\n    bind :2379\n    default_backend etcd_members\n\n"
        "backend etcd_members\n    balance roundrobin\n    option httpchk\n"
        "    http-check send meth GET uri /readyz ver HTTP/1.1 hdr Host etcd\n"
        "    http-check expect status 200\n"
        f"{servers}\n"
    )


def postgres_router(hosts: list[str], *, local: bool) -> str:
    bind = "127.0.0.1:5432" if local else ":5432"
    servers = "\n".join(
        f"    server pg{index} {host} check port 8008 inter 1s fastinter 250ms fall 2 rise 2 "
        "init-state fully-down on-marked-down shutdown-sessions"
        for index, host in enumerate(hosts, 1)
    )
    return (
        "global\n    maxconn 4096\n    tune.lua.bool-sample-conversion normal\n"
        "    lua-load /usr/local/etc/haproxy/election.lua\n\n"
        "defaults\n    mode tcp\n    timeout connect 5s\n    timeout check 2s\n    timeout client 30m\n    timeout server 30m\n\n"
        f"{router_readiness('postgresql_primary_nodes')}"
        f"frontend postgresql_primary\n    bind {bind}\n"
        f"{primary_gate('postgresql_primary_nodes', wait_for_election=len(hosts) > 1)}"
        "backend postgresql_primary_nodes\n    option httpchk\n"
        "    http-check send meth GET uri /primary ver HTTP/1.1 hdr Host patroni\n"
        "    http-check expect status 200\n"
        f"{servers}\n"
    )

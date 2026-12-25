"""Least-privilege ClickHouse accounts scoped to the private application hosts."""

import re
import hashlib
from collections.abc import Callable
from enum import Enum
from typing import Any
from xml.etree import ElementTree as ET

from tools.self_managed_deploy.compose_config import application_addresses

READ_TABLES = (
    "metrics4_attributes",
    "metrics4_names",
    "metrics4_samples",
    "metrics4_series",
    "logs_distributed",
    "log_attributes_distributed",
)


COHORT_TABLES = ("events", "flag_evaluations", "person_distinct_id_overrides", "person")


class Reader(Enum):
    SNUFFLE = "snuffle"
    COHORTS = "cohorts"

    @property
    def username(self) -> str:
        return "self_managed_" + self.value

    @property
    def tables(self) -> tuple[str, ...]:
        return READ_TABLES if self == Reader.SNUFFLE else COHORT_TABLES

    @property
    def target(self) -> str:
        return f"/etc/clickhouse-server/users.d/self-managed-{self.value}.xml"

    def password(self, endpoints: dict[str, Any]) -> str | None:
        key = f"clickhouse_{self.value}_password"
        if self == Reader.SNUFFLE:
            if key not in endpoints:
                return None
        elif endpoints.get("realtime_cohort_mode", "stream") == "stream":
            return None
        password = endpoints.get(key)
        if (
            not isinstance(password, str)
            or not re.fullmatch(r"[a-f0-9]{64}", password)
            or any(
                password == value
                for name, value in endpoints.items()
                if name != key and name.endswith(("_password", "_secret_access_key"))
            )
        ):
            raise ValueError(f"Use a separate 32-byte lowercase hex secret for {key}.")
        return password


def configure_reader(compose: dict[str, Any], endpoints: dict[str, Any], reader: Reader = Reader.SNUFFLE) -> None:
    password = reader.password(endpoints)
    if password is None:
        return
    config = ET.Element("yandex")
    profile = ET.SubElement(ET.SubElement(config, "profiles"), reader.username)
    ET.SubElement(profile, "profile").text = "default"
    ET.SubElement(profile, "readonly").text = "2"
    user = ET.SubElement(ET.SubElement(config, "users"), reader.username)
    ET.SubElement(user, "password_sha256_hex").text = hashlib.sha256(password.encode()).hexdigest()
    ET.SubElement(user, "profile").text = reader.username
    ET.SubElement(user, "quota").text = "default"
    networks = ET.SubElement(user, "networks")
    for ip in application_addresses(endpoints.get("app_addresses")).values():
        ET.SubElement(networks, "ip").text = ip
    grants = ET.SubElement(user, "grants")
    for table in reader.tables:
        ET.SubElement(grants, "query").text = f"GRANT SELECT ON posthog.{table}"
    compose["configs"][f"clickhouse-{reader.value}"] = {"content": ET.tostring(config, encoding="unicode")}
    compose["services"]["clickhouse"]["configs"].append(
        {"source": f"clickhouse-{reader.value}", "target": reader.target}
    )


def expected_reader_hosts(clickhouse: dict, configs: dict, reader: Reader = Reader.SNUFFLE) -> set[str]:
    sources = [
        entry["source"]
        for entry in clickhouse.get("configs", [])
        if isinstance(entry, dict) and entry.get("target") == reader.target
    ]
    if not sources:
        return set()
    if len(sources) != 1:
        raise ValueError("Expected one ClickHouse reader configuration.")
    try:
        root = ET.fromstring(configs[sources[0]]["content"])
    except (ET.ParseError, KeyError) as error:
        raise ValueError("Missing or invalid ClickHouse reader configuration.") from error
    addresses = [e.text for e in root.findall(f"./users/{reader.username}/networks/ip")]
    if len(addresses) != 2:
        raise ValueError("The ClickHouse reader requires two app addresses.")
    return set(application_addresses({"app-1": addresses[0], "app-2": addresses[1]}).values())


def check_readers(
    query: Callable[[str], list[dict]], members: set[tuple[str, str]], hosts: set[str], reader: Reader = Reader.SNUFFLE
) -> int:
    if not hosts:
        return 0
    users = query(f"""
        SELECT getMacro('shard') AS shard, getMacro('replica') AS replica, host_ip AS origins
        FROM clusterAllReplicas('posthog_migrations',system.users)
        WHERE name='{reader.username}' AND storage='users_xml' AND auth_type=['sha256_password']
            AND empty(host_names) AND empty(host_names_regexp) AND empty(host_names_like)
    """)
    grants = query(f"""
        SELECT getMacro('shard') AS shard, getMacro('replica') AS replica, count() AS entries,
            groupArrayIf(ifNull(table, ''), access_type='SELECT' AND database='posthog' AND isNull(column)
                AND NOT is_partial_revoke AND NOT grant_option AND NOT is_wildcard) AS readable
        FROM clusterAllReplicas('posthog_migrations',system.grants)
        WHERE user_name='{reader.username}' GROUP BY shard,replica
    """)
    profiles = query(f"""
        SELECT getMacro('shard') AS shard, getMacro('replica') AS replica
        FROM clusterAllReplicas('posthog_migrations',system.settings_profile_elements)
        WHERE user_name='{reader.username}' OR profile_name='{reader.username}'
        GROUP BY shard,replica
        HAVING countIf(user_name='{reader.username}' AND inherit_profile='{reader.username}')=1
            AND countIf(profile_name='{reader.username}' AND setting_name='readonly' AND value='2')=1
    """)
    roles = query(f"""
        SELECT DISTINCT getMacro('shard') AS shard, getMacro('replica') AS replica
        FROM clusterAllReplicas('posthog_migrations',system.role_grants)
        WHERE user_name='{reader.username}'
    """)
    allowed = {(r["shard"], r["replica"]) for r in users if set(r["origins"]) == hosts}
    allowed &= {
        (r["shard"], r["replica"])
        for r in grants
        if int(r["entries"]) == len(reader.tables) and set(r["readable"]) == set(reader.tables)
    }
    allowed &= {(r["shard"], r["replica"]) for r in profiles}
    allowed -= {(r["shard"], r["replica"]) for r in roles}
    return len(members - allowed)

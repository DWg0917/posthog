import re
import logging
from functools import cache
from typing import Optional

from infi.clickhouse_orm import migrations

from posthog import settings
from posthog.clickhouse.client.connection import DATA_NODE_ROLES, SINGLE_SHARD_DATA_NODE_ROLES, ClickHouseUser, NodeRole
from posthog.clickhouse.cluster import ClickhouseCluster, Query, get_cluster
from posthog.clickhouse.logs import WRITABLE_LOGS34_TABLE_SQL
from posthog.clickhouse.self_managed_signals import (
    SIGNAL_LAYOUT_SQL,
    SIGNAL_OBJECTS,
    sharded_signals_enabled,
    verify_signal_objects,
    writable_trace_spans_sql,
)
from posthog.run_mode import run_mode
from posthog.settings.data_stores import (
    CLICKHOUSE_CLUSTER,
    CLICKHOUSE_MIGRATIONS_CLUSTER,
    CLICKHOUSE_MIGRATIONS_HOST,
    CLICKHOUSE_SATELLITE_CLUSTERS,
)

logger = logging.getLogger("migrations")


def _self_managed_cluster() -> bool:
    return settings.SELF_MANAGED_CLICKHOUSE_CLUSTER and not settings.EE_AVAILABLE


@cache
def get_migrations_cluster() -> ClickhouseCluster:
    return get_cluster(
        host=CLICKHOUSE_MIGRATIONS_HOST,
        cluster=CLICKHOUSE_MIGRATIONS_CLUSTER,
        data_cluster=CLICKHOUSE_CLUSTER,
        satellite_clusters=None if _self_managed_cluster() else CLICKHOUSE_SATELLITE_CLUSTERS or None,
        ch_user=ClickHouseUser.MIGRATIONS,
    )


def check_self_managed_signal_layout(*, complete: bool) -> None:
    if not _self_managed_cluster():
        return
    cluster = get_migrations_cluster()
    query = Query(
        SIGNAL_LAYOUT_SQL,
        {"database": settings.CLICKHOUSE_LOGS_CLUSTER_DATABASE, "names": SIGNAL_OBJECTS},
        settings={"readonly": "1", "max_execution_time": "30"},
    )
    hosts = cluster.map_all_hosts(query).result()
    if not hosts:
        raise RuntimeError("No ClickHouse nodes returned their log and trace layout.")
    for host, rows in hosts.items():
        try:
            verify_signal_objects(rows, complete=complete)
        except ValueError as error:
            raise RuntimeError(
                f"Invalid log and trace layout on shard {host.shard_num}, replica {host.replica_num}. {error}"
            ) from error


def collapses_to_all_nodes() -> bool:
    return (settings.E2E_TESTING or not run_mode().is_deployed_cloud) and not settings.MULTINODE_CLICKHOUSE


def _replication_groups(cluster: ClickhouseCluster, database: str, table: str) -> int:
    replicas = cluster.map_all_hosts(
        Query(
            "SELECT zookeeper_path FROM system.replicas WHERE database = %(database)s AND table = %(table)s",
            {"database": database, "table": table},
        )
    ).result()
    paths = {rows[0][0] for rows in replicas.values() if rows}
    if not paths:
        return 0
    if not all(replicas.values()):
        raise RuntimeError(f"Missing replicated table {table} on some ClickHouse nodes")
    if len(paths) > 1:
        shards = {(host.shard_num, rows[0][0]) for host, rows in replicas.items()}
        if len(paths) != cluster.num_shards or len(shards) != cluster.num_shards:
            raise RuntimeError(f"Inconsistent replication paths for {table}")
    return len(paths)


# Match only Distributed engines in the repository's CREATE TABLE statements.
_CREATE_TABLE = re.compile(
    r"\s*CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:`?\w+`?\.)?`?(\w+)`?(?=\s|\()", re.IGNORECASE
)
_DISTRIBUTED_ENGINE = re.compile(
    r"\bENGINE\s*=\s*Distributed\(\s*'?(\w+)'?\s*,\s*'?(\w+)'?\s*,\s*'?(\w+)'?\s*[,)]", re.IGNORECASE
)


def _self_managed_engine(cluster: ClickhouseCluster, sql: str) -> str:
    table = _CREATE_TABLE.match(sql)
    if not table:
        return sql
    engine = _DISTRIBUTED_ENGINE.search(sql)
    if not engine:
        return sql
    origin, database, target = engine.groups()
    destination = origin
    if origin == settings.CLICKHOUSE_AUX_CLUSTER and _replication_groups(cluster, database, target) == 1:
        # Aux contains both sharded data and tables replicated across every shard.
        # Reading one copy per shard would count the latter more than once.
        destination = settings.CLICKHOUSE_SINGLE_SHARD_CLUSTER
    elif origin == settings.CLICKHOUSE_CLUSTER and table[1].startswith("writable_"):
        destination = settings.CLICKHOUSE_WRITABLE_CLUSTER
    if destination == origin:
        return sql
    if not re.fullmatch(r"\w+", destination):
        raise ValueError("Invalid ClickHouse cluster name")
    return sql[: engine.start(1)] + destination + sql[engine.end(1) :]


def _self_managed_ddl(cluster: ClickhouseCluster, sql: str) -> None:
    # Older migrations predate the routing flags. A replicated ALTER must be submitted
    # once per Keeper path, even when every node has every role.
    query = Query(_self_managed_engine(cluster, sql))
    if re.search(r"\bON\s+CLUSTER\s+", sql, re.IGNORECASE):
        cluster.any_host(query).result()
        return
    target = re.match(
        r"\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:`?(\w+)`?\.)?`?(\w+)`?(?=\s)",
        sql,
        re.IGNORECASE,
    )
    if target:
        database, table = target.groups()
        groups = _replication_groups(cluster, database or settings.CLICKHOUSE_DATABASE, table)
        if groups:
            query.settings = {"alter_sync": "2"}
            if groups == 1:
                cluster.any_host(query).result()
            else:
                cluster.map_one_host_per_shard(query).result()
            return
    cluster.map_all_hosts(query).result()
    created = _CREATE_TABLE.match(sql)
    if created and sharded_signals_enabled():
        # Migrations 0280 and 0290 attach the Kafka views in the same batch as their storage tables.
        writer_sql = {"logs34": WRITABLE_LOGS34_TABLE_SQL, "trace_spans": writable_trace_spans_sql}.get(created[1])
        if writer_sql is not None:
            cluster.map_all_hosts(Query(writer_sql())).result()


def run_sql_with_exceptions(
    sql: str,
    node_roles: list[NodeRole] | NodeRole | None = None,
    sharded: Optional[bool] = None,
    is_alter_on_replicated_table: Optional[bool] = None,
    require_hosts: bool = False,
):
    """
    Executes a SQL query on each node separately with specific options, handling distributed execution and node roles.

    This function executes a given SQL statement with the ability to target specific
    roles and node configurations. It supports distributed query execution for sharded
    or non-sharded deployments and takes into account cluster configurations. Additionally,
    it accommodates operations such as those on replicated tables.

    Parameters:
    sql: str
        The SQL query to be executed.
    node_roles: List of roles to execute the migration on, optional (default is NodeRole.DATA if not specified)
        Specifies which type of node the query should target during execution.
        In general, run everything on NodeRole.DATA except changes to sharded tables / writable distributed tables.
    sharded: bool, optional (default is False)
        Indicates if the migration is on a sharded table
    is_alter_on_replicated_table: bool, optional (default is False)
        Specifies whether the query is an ALTER statement executed on replicated tables.
        This will run on just one host per shard or one host for the whole cluster if there is no sharding.
    require_hosts: bool, optional (default is False)
        Raises when none of the requested node roles exist in the migration topology.

    Returns:
    migrations.RunPython
        A high-level representation capable of running the migration query in the specified
        context, including its distribution across nodes based on input parameters.

    Raises:
    AssertionError
        Raised in certain scenarios when the input arguments conflict with the expected
        configuration, such as when the sharded flag is set for roles other than DATA.
    """

    if node_roles and not isinstance(node_roles, list):
        node_roles = [node_roles]

    node_roles_list: list[NodeRole] = node_roles if isinstance(node_roles, list) else [NodeRole.DATA]

    # Store original node_roles for validation purposes before debug override
    original_node_roles = node_roles_list

    if collapses_to_all_nodes():
        # In E2E tests, debug mode and hobby deployments, we run migrations on ALL nodes
        # because we don't have different ClickHouse topologies yet in Docker.
        # MULTINODE_CLICKHOUSE opts back into role-based routing so the smoke-test
        # stack can verify migrations actually land on the correct cluster.
        node_roles_list = [NodeRole.ALL]

    def run_migration():
        cluster = get_migrations_cluster()

        if _self_managed_cluster():
            return _self_managed_ddl(cluster, sql)

        query = Query(sql)

        if sharded and is_alter_on_replicated_table:
            is_local_or_test = collapses_to_all_nodes()
            single_role = node_roles_list[0] if len(node_roles_list) == 1 else None
            assert is_local_or_test or (single_role is not None and single_role in DATA_NODE_ROLES), (
                "When running migrations on sharded tables, node_roles must be exactly one of "
                f"{sorted(r.name for r in DATA_NODE_ROLES)}"
            )
            # Satellite clusters are single-shard and live in __extra_hosts, which
            # map_one_host_per_shard cannot reach; any_host_by_roles can.
            if not is_local_or_test and single_role in SINGLE_SHARD_DATA_NODE_ROLES:
                logger.info("       Running ALTER on sharded replicated table on one host of role %s", single_role)
                return cluster.any_host_by_roles(query, node_roles=node_roles_list).result()
            return cluster.map_one_host_per_shard(query).result()
        elif is_alter_on_replicated_table:
            logger.info("       Running ALTER on replicated table on just one host")
            return cluster.any_host_by_roles(query, node_roles=node_roles_list).result()
        else:
            return cluster.map_hosts_by_roles(query, node_roles=node_roles_list, require_hosts=require_hosts).result()

    operation = migrations.RunPython(lambda _: run_migration())

    # Attach metadata for validation tools
    # Use original_node_roles (before debug override) for validation purposes
    operation._sql = sql
    operation._node_roles = original_node_roles
    # node_roles_list reflects the debug/hobby override (e.g. collapsed to NodeRole.ALL),
    # i.e. the roles this migration actually targets under the current settings.
    operation._effective_node_roles = node_roles_list
    operation._sharded = sharded
    operation._is_alter_on_replicated_table = is_alter_on_replicated_table
    operation._require_hosts = require_hosts

    return operation

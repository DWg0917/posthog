"""Prepare private Compose files together and check a single file on its target host."""

import os
import re
import sys
import json
import stat
import hashlib
import argparse
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.cli import REPOSITORY_ROOT, resolve_application
from tools.self_managed_deploy.compact import check_node_address, check_storage_mounts, endpoint_layout, local_addresses
from tools.self_managed_deploy.data_services import clickhouse_shards, render_data_node_compose
from tools.self_managed_deploy.env_config import cluster_app_addresses, read_ai_config
from tools.self_managed_deploy.ingress import INGRESS_MODES
from tools.self_managed_deploy.operations import _missing_local_paths
from tools.self_managed_deploy.renderer import render_multihost_compose

MANIFEST = "release.manifest.json"
NODE = re.compile(r"[a-z][a-z0-9-]{0,30}")


def _private(path: Path, *, directory: bool = False) -> None:
    info = path.lstat()
    check = stat.S_ISDIR if directory else stat.S_ISREG
    if not check(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError("Use private files and directories owned by the deployment account.")


def _save(path: Path, data: dict[str, Any]) -> str:
    raw = (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode()
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as file:
        file.write(raw)
        file.flush()
        os.fsync(file.fileno())
    return hashlib.sha256(raw).hexdigest()


def _preflight(path: Path) -> None:
    result = subprocess.run(
        ["docker", "compose", "--profile", "*", "-f", str(path), "config", "--format", "json"],
        capture_output=True,
        check=True,
        timeout=60,
    )
    config = json.loads(result.stdout)
    if not config.get("services") or _missing_local_paths(config):
        raise ValueError(f"Check services, build paths and mounts for {path.stem}.")


def prepare(args: argparse.Namespace) -> str:
    dest = args.directory
    if dest.resolve().is_relative_to(REPOSITORY_ROOT):
        raise ValueError("Choose a private output directory outside the repository.")
    if dest.exists():
        raise FileExistsError
    for path in (args.endpoints, args.env_file):
        _private(path)
    cluster = json.loads(args.cluster.read_bytes())
    endpoints = json.loads(args.endpoints.read_bytes())
    apps = cluster_app_addresses(cluster)
    if endpoints.get("app_addresses") != apps:
        raise ValueError("The application host addresses differ between the cluster and the endpoints.")
    layout = endpoint_layout(endpoints, cluster)
    data = (
        layout.addresses if layout else {n["name"]: n["address"] for group in clickhouse_shards(cluster) for n in group}
    )
    ai = read_ai_config(args.ai_config) if args.ai_config else None
    geoip = args.geoip_directory.resolve() if args.geoip_directory else None
    resolved = resolve_application(REPOSITORY_ROOT / "docker-compose.hobby.yml", args.env_file)
    dest.mkdir(mode=0o700)
    nodes = {}
    for name, address in (apps | data).items():
        if name in apps:
            config = render_multihost_compose(
                resolved,
                endpoints,
                args.ingress,
                node_name=name,
                build_context=str(REPOSITORY_ROOT),
                ai_config=ai,
                geoip_directory=geoip,
            )
        else:
            config = render_data_node_compose(cluster, name, endpoints)
        path = dest / f"{name}.json"
        digest = _save(path, config)
        _preflight(path)
        nodes[name] = {"address": address, "sha256": digest}
    return _save(dest / MANIFEST, {"format": 1, "repository": str(REPOSITORY_ROOT), "nodes": nodes})


def verify(directory: Path, digest: str, node: str, *, on_host: bool, prepare_storage: bool = False) -> None:
    if prepare_storage and not on_host:
        raise ValueError("Use --on-host to prepare data directories.")
    if not NODE.fullmatch(node) or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Check the node name and trusted manifest SHA-256.")
    _private(directory, directory=True)
    manifest = directory / MANIFEST
    _private(manifest)
    data = manifest.read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("The manifest differs from the trusted digest.")
    metadata = json.loads(data)
    if (
        metadata.get("format") != 1
        or metadata.get("repository") != str(REPOSITORY_ROOT)
        or node not in metadata["nodes"]
    ):
        raise ValueError("Check the manifest version, checkout location and target node.")
    entry = metadata["nodes"][node]
    path = directory / f"{node}.json"
    _private(path)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != entry["sha256"]:
        raise ValueError("The Compose file differs from this node's release.")
    if on_host:
        addresses = local_addresses()
        if entry["address"] not in addresses:
            raise ValueError("The expected private address is missing from this host.")
        check_node_address(json.loads(raw), addresses=addresses)
    _preflight(path)
    if on_host:
        check_storage_mounts(json.loads(raw), prepare=prepare_storage)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    create = sub.add_parser("prepare")
    for option in ("directory", "cluster", "endpoints", "env-file"):
        create.add_argument("--" + option, type=Path, required=True)
    create.add_argument("--geoip-directory", type=Path)
    create.add_argument("--ai-config", type=Path)
    create.add_argument("--ingress", choices=INGRESS_MODES, required=True)
    check = sub.add_parser("verify")
    check.add_argument("--directory", type=Path, required=True)
    check.add_argument("--node", required=True)
    check.add_argument("--manifest-sha256", required=True)
    check.add_argument(
        "--on-host", action="store_true", help="Require the target private IPv4 address on this Linux host."
    )
    check.add_argument(
        "--prepare-storage",
        action="store_true",
        help="Create missing volume directories on the verified compact data mount.",
    )
    args = parser.parse_args(argv)
    try:
        if args.command == "prepare":
            sys.stdout.write(f"Configuration manifest SHA-256 {prepare(args)}\n")
        else:
            verify(
                args.directory,
                args.manifest_sha256,
                args.node,
                on_host=args.on_host,
                prepare_storage=args.prepare_storage,
            )
            sys.stdout.write(f"Verified the Compose configuration for {args.node}\n")
    except FileExistsError:
        sys.stderr.write("Use a new output directory. Existing files have been preserved.\n")
        return 2
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.SubprocessError) as error:
        sys.stderr.write(
            f"Configuration {args.command} failed ({type(error).__name__}). Check private files, node settings, Docker Compose and local paths.\n"
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

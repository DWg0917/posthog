"""Reuse a verified set of locally built PostHog images on another Linux Docker host."""

import os
import re
import sys
import gzip
import json
import hashlib
import argparse
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import BinaryIO

from tools.self_managed_deploy.build_space import DEFAULT_RESERVE_GIB, build_filesystems, check_space, run_with_reserve
from tools.self_managed_deploy.data_services import REPOSITORY_ROOT

LOCAL_TAG = re.compile(
    r"(?:private-posthog-[a-z][a-z0-9-]*|posthog-(?:postgres-ha|redis-ha|valkey-ha|flags-cache-builder)):[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}"
)
IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
ARCHIVE = "images.tar.gz"
MANIFEST = "manifest.json"


def private_file(path: Path) -> None:
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError("Use private, regular files for the deployment and image bundle.")


def required_images(files: Sequence[Path]) -> list[str]:
    images: set[str] = set()
    for path in files:
        private_file(path)
        config = json.loads(path.read_bytes())
        if not isinstance(config, dict) or not isinstance(config.get("services"), dict) or not config["services"]:
            raise ValueError("Expected a rendered Compose JSON file.")
        for service in config["services"].values():
            if not isinstance(service, dict) or not isinstance(service.get("image"), str):
                raise ValueError("Each service needs an explicit image.")
            image = service["image"]
            if LOCAL_TAG.fullmatch(image):
                images.add(image)
            elif "build" in service or image.startswith("private-posthog-"):
                raise ValueError("Unexpected local image. Check the rendered service definitions.")
    if not images:
        raise ValueError("These services do not use any locally built images.")
    return sorted(images)


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True, timeout=30).stdout.strip()


def platform() -> str:
    value = docker("version", "--format", "{{.Server.Os}}/{{.Server.Arch}}")
    if not re.fullmatch(r"linux/[a-z0-9_]+", value):
        raise ValueError("Select a Linux Docker host.")
    return value


def inventory(images: Sequence[str], target: str) -> dict[str, str]:
    result = {}
    for image in images:
        info = docker("image", "inspect", "--format", "{{.Id}} {{.Os}}/{{.Architecture}}", image).split()
        if len(info) != 2 or not IMAGE_ID.fullmatch(info[0]) or info[1] != target:
            raise ValueError(f"Check the image ID and target platform for {image}.")
        result[image] = info[0]
    return result


def digest(file: BinaryIO) -> str:
    value = hashlib.sha256()
    while chunk := file.read(1024**2):
        value.update(chunk)
    return value.hexdigest()


def save_images(images: list[str], archive: BinaryIO, directory: Path, reserve_gib: int) -> None:
    with subprocess.Popen(
        ["docker", "image", "save", *images], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
    ) as process:
        try:
            assert process.stdout is not None
            written = 0
            with gzip.GzipFile(filename="", mode="wb", fileobj=archive, compresslevel=1, mtime=0) as compressed:
                while chunk := process.stdout.read(4 * 1024**2):
                    check_space([directory], reserve_gib)
                    compressed.write(chunk)
                    written += len(chunk)
            if process.wait() or not written:
                raise ValueError("Docker could not export the selected tags.")
        finally:
            if process.poll() is None:
                process.kill()


def pack(images: list[str], directory: Path, reserve_gib: int) -> str:
    check_space([directory.parent], reserve_gib)
    target = platform()
    ids = inventory(images, target)
    directory.mkdir(mode=0o700)
    archive = directory / ARCHIVE
    manifest = directory / MANIFEST
    try:
        with os.fdopen(os.open(archive, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600), "w+b") as output:
            save_images(images, output, directory, reserve_gib)
            output.flush()
            os.fsync(output.fileno())
            output.seek(0)
            checksum = digest(output)
        check_space([directory], reserve_gib)
        if inventory(images, target) != ids:
            raise ValueError("An image changed during export. Finish all builds before retrying.")
        details = (
            json.dumps(
                {"version": 1, "platform": target, "images": ids, "archive_sha256": checksum},
                sort_keys=True,
                indent=2,
            ).encode()
            + b"\n"
        )
        with os.fdopen(os.open(manifest, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
            stream.write(details)
            stream.flush()
            os.fsync(stream.fileno())
        return hashlib.sha256(details).hexdigest()
    except BaseException:
        manifest.unlink(missing_ok=True)
        archive.unlink(missing_ok=True)
        directory.rmdir()
        raise


def verify(images: list[str], directory: Path, expected: str, *, install: bool, reserve_gib: int) -> None:
    if not directory.is_dir() or directory.stat().st_mode & 0o077:
        raise ValueError("Use a private bundle directory.")
    manifest = directory / MANIFEST
    archive = directory / ARCHIVE
    private_file(manifest)
    private_file(archive)
    if manifest.stat().st_size > 128 * 1024:
        raise ValueError("Unexpected manifest size.")
    raw = manifest.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("The manifest does not match the checksum from the builder.")
    data = json.loads(raw)
    if not isinstance(data, dict) or data.get("version") != 1 or not isinstance(data.get("images"), dict):
        raise ValueError("Unsupported image manifest.")
    ids = data["images"]
    if any(not LOCAL_TAG.fullmatch(k) or not isinstance(v, str) or not IMAGE_ID.fullmatch(v) for k, v in ids.items()):
        raise ValueError("Invalid image in manifest.")
    if not set(images) <= ids.keys():
        raise ValueError("The bundle lacks images required by this node.")
    with archive.open("rb") as stream:
        if digest(stream) != data.get("archive_sha256"):
            raise ValueError("The image archive is incomplete or has changed.")
        if not install:
            return
        target = platform()
        if target != data.get("platform"):
            raise ValueError("The bundle and Docker host use different platforms.")
        missing = False
        for image, image_id in ids.items():
            current = docker("image", "ls", "--quiet", "--no-trunc", image)
            if current and current != image_id:
                raise ValueError(f"Refusing to replace an existing image tag for {image}.")
            if not current:
                missing = True
        if missing:
            stream.seek(0)
            run_with_reserve(["docker", "image", "load", "--quiet"], build_filesystems(), reserve_gib, source=stream)
        if inventory(sorted(ids), target) != ids:
            raise ValueError("The imported image IDs do not match the builder. Do not start this host.")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("pack", "verify", "install"))
    parser.add_argument(
        "--compose", type=Path, action="append", required=True, help="Rendered JSON. Repeat to combine hosts."
    )
    parser.add_argument("--directory", type=Path, required=True, help="Private bundle path outside the checkout.")
    parser.add_argument("--manifest-sha256", help="Trusted checksum printed by the builder.")
    parser.add_argument("--reserve-gib", type=int, default=DEFAULT_RESERVE_GIB)
    args = parser.parse_args(argv)
    directory = args.directory.resolve()
    if directory.is_relative_to(REPOSITORY_ROOT) or args.directory.is_symlink():
        parser.error("Choose a bundle directory outside the checkout without a symbolic link.")
    if args.reserve_gib < 1 or (args.action == "pack") != (args.manifest_sha256 is None):
        parser.error("Use a positive reserve. Supply --manifest-sha256 only for verify and install.")
    try:
        images = required_images(args.compose)
        if args.action == "pack":
            sys.stdout.write(f"Manifest SHA-256 {pack(images, directory, args.reserve_gib)}\n")
        else:
            verify(
                images, directory, args.manifest_sha256, install=args.action == "install", reserve_gib=args.reserve_gib
            )
            sys.stdout.write(f"Verified {len(images)} required image tags.\n")
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError, UnicodeError):
        sys.stderr.write(
            "Image bundle operation failed. Check private files, Docker access, image tags and free space.\n"
        )
        return 1
    except ValueError as error:
        sys.stderr.write(f"{error}\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

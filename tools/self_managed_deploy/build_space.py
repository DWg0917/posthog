import os
import shutil
import signal
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import BinaryIO

DEFAULT_RESERVE_GIB = 12


def build_filesystems() -> list[Path]:
    root = subprocess.run(
        ["docker", "info", "--format", "{{.DockerRootDir}}"], capture_output=True, text=True, check=True, timeout=15
    ).stdout.strip()
    if not root or not Path(root).is_absolute() or not Path(root).is_dir():
        raise ValueError("Run the build on the Docker host or specify its local storage paths with --build-storage.")
    paths = [Path(root)]
    containerd = Path("/var/lib/containerd")
    if containerd.is_dir() and containerd.stat().st_dev != paths[0].stat().st_dev:
        paths.append(containerd)
    return paths


def check_space(paths: Sequence[Path], reserve_gib: int) -> None:
    if reserve_gib < 1 or not paths:
        raise ValueError("Supply the build storage directory and a positive disk reserve in GiB.")
    for path in paths:
        try:
            free = shutil.disk_usage(path).free
        except OSError as error:
            raise ValueError(f"Cannot check build storage at {path}.") from error
        if free < reserve_gib * 1024**3:
            raise ValueError(
                f"Only {free / 1024**3:.1f} GiB free at {path}. "
                f"The configured reserve is {reserve_gib} GiB. Free space or use a separate disk."
            )


def run_build(command: list[str], paths: Sequence[Path], reserve_gib: int) -> None:
    run_with_reserve(command, paths, reserve_gib)


def run_with_reserve(
    command: list[str], paths: Sequence[Path], reserve_gib: int, *, source: BinaryIO | None = None
) -> None:
    check_space(paths, reserve_gib)
    with (
        subprocess.Popen(command, start_new_session=True)
        if source is None
        else subprocess.Popen(
            command, stdin=source, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True
        )
    ) as process:
        try:
            while True:
                try:
                    code = process.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    check_space(paths, reserve_gib)
                    continue
                if code:
                    raise subprocess.CalledProcessError(code, command)
                check_space(paths, reserve_gib)
                return
        finally:
            if process.poll() is None:
                # Compose can launch buildx as a child. Stop the whole group when storage runs low.
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass

"""Trust only the disposable lab load balancer inside its two isolated Chromium containers."""

from __future__ import annotations

import io
import ssl
import json
import hashlib
import logging
import tarfile
import tempfile
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

from tools.self_managed_deploy.app_lab import APP_PROJECT, DOMAIN

if TYPE_CHECKING:
    from tools.self_managed_deploy.app_probe import AppProbe

logger = logging.getLogger(__name__)

INSTALL_PROFILE = """
set -eu
umask 077
test "$(id -un)" = blessuser && test "$(id -u)" != 0 || exit 1
test "$HOME" = /home/blessuser
test ! -L "$HOME/.pki"
mkdir -p "$HOME/.pki"
cd "$HOME/.pki"
test ! -L nssdb
if test -e nssdb; then
    test -f nssdb/.lab-root && test "$(cat nssdb/.lab-root)" = "$1" && test -s nssdb/cert9.db || exit 1
    cat >/dev/null
    exit 0
fi
test ! -e "$HOME/.local/share/pki/nssdb"
dir=$(mktemp -d ./lab.XXXXXXXX)
tar --no-same-owner -xf - -C "$dir" cert9.db key4.db
printf '%s' "$1" > "$dir/.lab-root"
mv -T "$dir" nssdb
"""

CHECK_HTTPS = """
import os
from urllib.parse import urlencode
from playwright.sync_api import sync_playwright
try:
    url = os.environ['BROWSERLESS_CDP_URL'] + '?' + urlencode({'token':os.environ['BROWSERLESS_TOKEN']})
    with sync_playwright() as playwright:
        browser = playwright.chromium.connect_over_cdp(url,timeout=20000)
        try:
            response = browser.new_page().goto("https://lab.example.com/_readyz?role=web", timeout=20000)
            if not response or response.status != 200 or not response.security_details() or response.request.redirected_from:
                raise ValueError
        finally:
            browser.close()
except Exception:
    raise SystemExit("Chromium could not load the lab readiness page over HTTPS.") from None
"""


def certificate_profile(pem: str, certutil: str) -> bytes:
    with tempfile.TemporaryDirectory() as directory:
        folder = Path(directory)
        args = [certutil, "-d", f"sql:{directory}"]

        def command(*flags: str) -> str:
            return subprocess.run([*args, *flags], check=True, text=True, capture_output=True, timeout=15).stdout

        (folder / "lab.crt").write_text(pem)
        command("-N", "--empty-password")
        command("-A", "-t", "C,,", "-n", "lab", "-i", str(folder / "lab.crt"))
        if ssl.PEM_cert_to_DER_cert(command("-L", "-a", "-n", "lab")) != ssl.PEM_cert_to_DER_cert(pem):
            raise RuntimeError("The exported lab root differs from the imported certificate.")
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as output:
            for name in ("cert9.db", "key4.db"):
                output.add(folder / name, arcname=name, recursive=False)
        return archive.getvalue()


def check_isolation(name: str, container: dict, network: dict, lb_id: str, *, project: str = APP_PROJECT) -> None:
    labels = container["Config"]["Labels"]
    expected = f"{project}_{name}"
    if (
        labels.get("com.docker.compose.project") != project
        or labels.get("com.docker.compose.service") != name
        or not container["State"]["Running"]
        or container["Mounts"]
        or container["HostConfig"]["Privileged"]
        or container["HostConfig"]["PortBindings"]
        or set(container["NetworkSettings"]["Networks"]) != {expected}
        or network["Name"] != expected
        or not network["Internal"]
        or container["Id"] not in network["Containers"]
        or lb_id not in network["Containers"]
    ):
        raise ValueError(f"Expected {name} and the lab load balancer on an isolated browser network.")


def prepare_browsers(probe: AppProbe, certutil: str) -> None:
    app = json.loads((probe.lab.directory / "app.json").read_text())
    lb = app["services"]["lab-lb"]
    lb_id = probe.compose("ps", "-q", "lab-lb").strip()
    pem = (probe.lab.directory / "lab-ca.pem").read_text().strip()
    live = probe.compose("exec", "-T", "lab-lb", "cat", "/data/caddy/pki/authorities/local/root.crt").strip()
    if pem != live or pem.count("BEGIN CERTIFICATE") != 1 or "PRIVATE KEY" in pem:
        raise RuntimeError("The lab CA must match the live load balancer's public root.")
    fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()
    browsers = {}
    for prefix in ("", "second-"):
        name = prefix + "browserless"
        if lb["networks"].get(name) != {"aliases": [DOMAIN]}:
            raise ValueError("Render the dual app lab with --report-export before testing report downloads.")
        worker = app["services"][prefix + "temporal-django-worker"]["environment"]
        if worker.get("BROWSERLESS_CDP_URL") != f"ws://{name}:3000" or worker.get("SITE_URL") != f"https://{DOMAIN}":
            raise ValueError("Expected a local browser and lab domain for report exports.")
        cid = probe.compose("ps", "-q", name).strip()

        def inspect(kind: str, key: str) -> dict:
            return json.loads(subprocess.check_output([*probe.docker, "inspect", "--type", kind, key], timeout=15))[0]

        check_isolation(
            name, inspect("container", cid), inspect("network", f"{probe.project}_{name}"), lb_id, project=probe.project
        )
        browsers[prefix] = cid
    profile = certificate_profile(pem, certutil)
    for prefix, cid in browsers.items():
        subprocess.run(
            [*probe.docker, "exec", "-i", cid, "sh", "-ec", INSTALL_PROFILE, "install", fingerprint],
            input=profile,
            check=True,
            timeout=30,
        )
        probe.compose("exec", "-T", prefix + "temporal-django-worker", "python", "-IB", "-c", CHECK_HTTPS, timeout=70)
        logger.info("Verified Chromium HTTPS through %sbrowserless.", prefix)

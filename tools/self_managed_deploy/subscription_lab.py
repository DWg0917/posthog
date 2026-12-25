"""Keep test reports and their TLS receivers inside the isolated dual-app lab."""

import ssl
import tempfile
import subprocess
from pathlib import Path
from typing import Any

from tools.self_managed_deploy.chat_fixture import MODEL
from tools.self_managed_deploy.identity import smtp_environment

MAIL_IMAGE = "maildev/maildev:2.0.5"
MAIL_CA = "/lab-mail.crt"
SENDERS = ("web", "worker", "temporal-django-worker")
TLS_CONFIG = """global
    maxconn 32
defaults
    mode tcp
    timeout connect 3s
    timeout client 30s
    timeout server 30s
listen reports
    bind :2465 ssl crt /lab-mail.pem
    server inbox {inbox}:1025 check
"""


def _certificate(host: str) -> tuple[str, str]:
    with tempfile.TemporaryDirectory() as directory:
        cert = Path(directory) / "certificate.pem"
        key = Path(directory) / "server.key"
        subprocess.run(
            [
                "openssl",
                "req",
                "-new",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "7",
                "-subj",
                f"/CN={host}",
                "-addext",
                f"subjectAltName=DNS:{host}",
                "-keyout",
                str(key),
                "-out",
                str(cert),
            ],
            capture_output=True,
            timeout=15,
            check=True,
        )
        certificate = cert.read_text(encoding="ascii")
        if "PRIVATE KEY" in certificate:
            raise ValueError("The client trust file must contain only the test certificate.")
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key)
        return certificate, key.read_text(encoding="ascii")


def _mail(host: str) -> dict[str, str]:
    return {
        **smtp_environment({"host": host, "port": 2465, "security": "tls", "from_email": "reports@example.com"}),
        "SSL_CERT_FILE": MAIL_CA,
    }


def add_subscription_fixture(app: dict[str, Any]) -> None:
    services = app["services"]
    for prefix in ("", "second-"):
        inbox = prefix + "lab-mail"
        host = prefix + "lab-smtp"
        cert, key = _certificate(host)
        app["networks"][inbox] = {"internal": True}
        app["configs"][host] = {"content": TLS_CONFIG.format(inbox=inbox)}
        app["configs"][host + "-certificate"] = {"content": cert}
        app["configs"][host + "-server"] = {"content": cert + key}
        services[inbox] = {
            "image": MAIL_IMAGE,
            "pull_policy": "never",
            "command": ["--silent", "--web-ip", "127.0.0.1"],
            "networks": {inbox: None},
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges"],
            "read_only": True,
            "tmpfs": ["/tmp:rw,noexec,nosuid,nodev,size=24m,mode=1777"],
            "mem_limit": "128m",
            "healthcheck": {
                "test": ["CMD", "wget", "-qO-", "http://127.0.0.1:1080/healthz"],
                "interval": "5s",
                "timeout": "3s",
                "retries": 8,
            },
        }
        services[host] = {
            "image": services[prefix + "postgres-router"]["image"],
            "pull_policy": "never",
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges"],
            "mem_limit": "64m",
            "networks": {"default": None, inbox: None},
            "depends_on": {inbox: {"condition": "service_healthy"}},
            "configs": [
                {"source": host, "target": "/usr/local/etc/haproxy/haproxy.cfg"},
                {"source": host + "-server", "target": "/lab-mail.pem"},
            ],
        }
        token = services[prefix + "lab-chat"]["environment"]["LAB_CHAT_TOKEN"]
        for name in SENDERS:
            service = services[prefix + name]
            env = service["environment"]
            if env.get("EMAIL_HOST") or env.get("POSTHOG_TRANSACTIONAL_EMAIL_API_KEY"):
                raise ValueError("Use a clean lab without other mail transports.")
            env.update(
                _mail(host),
                AI_GATEWAY_URL=f"http://{prefix}lab-chat:8080/v1",
                AI_GATEWAY_API_KEY=token,
                SELF_MANAGED_AI_MODEL=MODEL,
                SELF_MANAGED_AI_PROVIDER="fixture",
            )
            service.setdefault("configs", []).append({"source": host + "-certificate", "target": MAIL_CA})
            service.setdefault("depends_on", {})[host] = {"condition": "service_started"}
            service["depends_on"][prefix + "lab-chat"] = {"condition": "service_started"}


def require_subscription_fixture(app: dict[str, Any]) -> None:
    services = app["services"]
    for prefix in ("", "second-"):
        inbox = prefix + "lab-mail"
        host = prefix + "lab-smtp"
        receiver = services.get(inbox, {})
        gateway = services.get(host, {})
        chat = services.get(prefix + "lab-chat", {})
        token = chat.get("environment", {}).get("LAB_CHAT_TOKEN")
        if (
            not token
            or app["networks"].get(inbox) != {"internal": True}
            or receiver.get("image") != MAIL_IMAGE
            or receiver.get("command") != ["--silent", "--web-ip", "127.0.0.1"]
            or receiver.get("networks") != {inbox: None}
            or receiver.get("environment")
            or gateway.get("networks") != {"default": None, inbox: None}
            or app["configs"].get(host, {}).get("content") != TLS_CONFIG.format(inbox=inbox)
            or any(s.get("ports") or s.get("network_mode") for s in (receiver, gateway, chat))
        ):
            raise ValueError("Use an isolated mail receiver and model fixture on each lab host.")
        for name in SENDERS:
            env = services[prefix + name]["environment"]
            if (
                any(env.get(key) != value for key, value in _mail(host).items())
                or env.get("POSTHOG_TRANSACTIONAL_EMAIL_API_KEY")
                or env.get("AI_GATEWAY_URL") != f"http://{prefix}lab-chat:8080/v1"
                or env.get("AI_GATEWAY_API_KEY") != token
                or env.get("SELF_MANAGED_AI_MODEL") != MODEL
                or env.get("SELF_MANAGED_AI_PROVIDER") != "fixture"
            ):
                raise ValueError("Keep subscription workers on the lab mail and model fixtures.")

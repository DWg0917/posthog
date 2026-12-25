import re
from typing import Any


def is_hostname(domain: str) -> bool:
    if len(domain) > 253:
        return False
    labels = domain.rstrip(".").split(".")
    return bool(domain) and all(
        1 <= len(label) <= 63 and re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?", label) for label in labels
    )


def _configure_google_login(services: dict[str, Any], endpoints: dict[str, Any]) -> None:
    client = endpoints.get("google_oauth_client_id")
    secret = endpoints.get("google_oauth_client_secret")
    if client is None and secret is None:
        return
    if not all(isinstance(s, str) and re.fullmatch(r"[A-Za-z0-9._~-]{1,512}", s) for s in (client, secret)):
        raise ValueError("Configure both google_oauth_client_id and google_oauth_client_secret.")
    if "web" in services:
        services["web"]["environment"].update(
            SOCIAL_AUTH_GOOGLE_OAUTH2_KEY=client,
            SOCIAL_AUTH_GOOGLE_OAUTH2_SECRET=secret,
        )


def smtp_environment(smtp: object) -> dict[str, str]:
    if not isinstance(smtp, dict) or smtp.keys() - {"host", "port", "security", "from_email", "username", "password"}:
        raise ValueError("Use smtp.host, port, security, from_email and optional username and password.")
    host = smtp.get("host")
    if not isinstance(host, str) or not is_hostname(host):
        raise ValueError("Set smtp.host to the mail server hostname.")
    security = smtp.get("security")
    if security not in ("starttls", "tls"):
        raise ValueError("Set smtp.security to starttls or tls.")
    port = smtp.get("port", 587 if security == "starttls" else 465)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("Set smtp.port to a valid port number.")
    sender = smtp.get("from_email")
    if (
        not isinstance(sender, str)
        or not re.fullmatch(r"[^\s@<>]+@[^\s@<>]+", sender)
        or not is_hostname(sender.split("@")[1])
    ):
        raise ValueError("Set smtp.from_email to a single sender address.")
    username = smtp.get("username", "")
    password = smtp.get("password", "")
    if not all(isinstance(v, str) and v.isprintable() for v in (username, password)) or bool(username) != bool(
        password
    ):
        raise ValueError("Provide both smtp.username and smtp.password, or omit both.")
    return {
        "EMAIL_ENABLED": "true",
        "EMAIL_HOST": host,
        "EMAIL_PORT": str(port),
        "EMAIL_USE_TLS": str(security == "starttls").lower(),
        "EMAIL_USE_SSL": str(security == "tls").lower(),
        "EMAIL_DEFAULT_FROM": sender.replace("$", "$$"),
        "EMAIL_HOST_USER": username.replace("$", "$$"),
        "EMAIL_HOST_PASSWORD": password.replace("$", "$$"),
    }


def configure_identity(services: dict[str, Any], endpoints: dict[str, Any]) -> None:
    multi_org = endpoints.get("multi_org_enabled", False)
    if not isinstance(multi_org, bool):
        raise ValueError("multi_org_enabled must be a boolean")
    _configure_google_login(services, endpoints)
    mail = smtp_environment(endpoints["smtp"]) if "smtp" in endpoints else {}
    overrides = endpoints.get("service_environment_overrides", {})
    for name in ("web", "worker", "temporal-django-worker", "celery-beat"):
        if name not in services:
            continue
        environment = services[name]["environment"]
        environment["MULTI_ORG_ENABLED"] = str(multi_org).lower()
        if mail.keys() & overrides.get(name, {}).keys():
            raise ValueError("Use either smtp or service environment overrides for mail delivery.")
        if name != "celery-beat":
            environment.update(mail)

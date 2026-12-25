"""Validate the load balancer trust boundary and normalize Caddy upstream headers."""

import re
import json
import time
import ipaddress
import http.client

from tools.self_managed_deploy.compact import LAYOUT_LABEL
from tools.self_managed_deploy.compose_config import is_application_address
from tools.self_managed_deploy.identity import is_hostname

CADDY_IMAGE = "caddy:2.11.9@sha256:4851e54a46b206517c574821bb5cc67f170d2156041e9fbc4c9193b45e84a75b"
INGRESS_MODES = ("direct", "lb", "lb-source")
WEB_HEALTH_PATH = "/_readyz?role=web"
CAPTURE_HEALTH_PATH = "/_capture_readyz"
EVENT_PATHS = (
    "/e",
    "/e/*",
    "/batch",
    "/batch/*",
    "/capture",
    "/capture/*",
    "/i/v0",
    "/i/v0/*",
    "/i/v1/analytics/events",
    "/i/v1/analytics/events/",
)
EVENT_EXCLUSIONS = ("/i/v0/ai", "/i/v0/ai/*")

ORIGIN_HEALTH_PATH = "/_readyz?role=origin"
STABLE_CHUNK_CACHE = """
    @stableChunks {
        method GET HEAD
        path_regexp stableChunks ^/static/[A-Za-z0-9]+-S[0-9A-F]{10}[.]js$
    }
    header @stableChunks {
        match {
            status 200 304
            header Cache-Control "max-age=3600, public"
        }
        Cache-Control "max-age=604800, public, immutable"
    }"""


def origin_status(services: dict) -> dict[str, int]:
    proxy = services["proxy"]
    [port] = proxy["ports"]
    address = port["host_ip"]
    domain = proxy["environment"]["CADDY_HOST"].removeprefix("http://")
    if (
        not {"capture", "capture-standby"} <= services.keys()
        or not is_application_address(address)
        or port.get("target") != 80
        or port.get("published") != "80"
        or port.get("protocol") != "tcp"
        or not is_hostname(domain)
        or proxy["environment"]["CADDY_HOST"] != f"http://{domain}"
        or services["web"]["environment"]["SITE_URL"] != f"https://{domain}"
    ):
        raise ValueError("Use an app manifest with a private CLB listener.")

    compact = proxy.get("labels", {}).get(LAYOUT_LABEL) == "app"
    return probe_origin(address, domain, compact=compact, source_address=(address, 0))


def probe_origin(address: str, domain: str, *, compact: bool, source_address: tuple[str, int] | None) -> dict[str, int]:
    if not is_application_address(address) or not is_hostname(domain):
        raise ValueError("Use a private application address and a valid site domain.")
    dependencies = ("postgres", "cache", "frontend") if compact else ("postgres", "cache", "frontend", "capture")
    metrics = {"ok": 0, "probe_error": 1, "http_status": 0}
    start = time.monotonic()
    if compact:
        metrics.update(capture=0, capture_http_status=0)
        check = http.client.HTTPConnection(address, 80, timeout=3, source_address=source_address)
        try:
            check.request("GET", CAPTURE_HEALTH_PATH, headers={"Host": domain})
            status = check.getresponse().status
            metrics.update(capture_http_status=status, capture=int(status == 200))
        except (http.client.HTTPException, OSError):
            pass
        finally:
            check.close()
    connection = http.client.HTTPConnection(address, 80, timeout=3, source_address=source_address)
    try:
        connection.request("GET", WEB_HEALTH_PATH if compact else ORIGIN_HEALTH_PATH, headers={"Host": domain})
        response = connection.getresponse()
        metrics["http_status"] = response.status
        if response.status not in {200, 503}:
            return metrics
        data = response.read(4097)
        if len(data) > 4096:
            return metrics
        body = json.loads(data)
        if not isinstance(body, dict) or not all(isinstance(body.get(name), bool) for name in dependencies):
            return metrics
        metrics.update({name: int(body[name]) for name in dependencies})
        metrics["probe_error"] = 0
        metrics["ok"] = int(response.status == 200 and metrics["capture"] and all(body[name] for name in dependencies))
    except (http.client.HTTPException, OSError, ValueError, RecursionError):
        pass
    finally:
        connection.close()
        metrics["response_ms"] = round((time.monotonic() - start) * 1000)
    return metrics


def trusted_networks(raw: object) -> list[str]:
    if isinstance(raw, str):
        raw = [part.strip() for part in raw.split(",")]
    if not isinstance(raw, list):
        raise ValueError("Use a list of trusted proxy CIDRs.")
    result: list[str] = []
    for item in raw:
        if not isinstance(item, str) or "%" in item:
            raise ValueError("Invalid trusted proxy CIDR.")
        try:
            network = ipaddress.ip_network(item, strict=True)
        except ValueError as exc:
            raise ValueError("Invalid trusted proxy CIDR. Use the network address and prefix length.") from exc
        if network.prefixlen == 0 or network.network_address.is_unspecified or network.is_multicast:
            raise ValueError("Use specific trusted proxy CIDRs for the load balancer.")
        if isinstance(network, ipaddress.IPv6Network) and network.network_address.ipv4_mapped is not None:
            raise ValueError("Use native IPv4 trusted proxy CIDRs for IPv4 peers.")
        if str(network) in result:
            raise ValueError("The trusted proxy CIDRs must not contain duplicates.")
        result.append(str(network))
    return result


def capture_failover(caddyfile: str, *, replay_v1: bool = False) -> str:
    def upstream(match: re.Match[str]) -> str:
        indent = match["indent"]
        lines = [
            "reverse_proxy capture:3000 capture-standby:3000 {",
            "    lb_policy first",
            "    lb_retries 1",
            "    lb_try_duration 2s",
            "    lb_try_interval 100ms",
            *(
                ["    request_buffers 100000", "    lb_retry_match method POST"]
                if replay_v1
                else ["    lb_retry_match method OPTIONS"]
            ),
            "    health_uri /_readiness",
            "    health_status 200",
            "    health_interval 2s",
            "    health_timeout 1s",
            "    fail_duration 4s",
            "    max_fails 1",
            "    transport http {",
            "        dial_timeout 750ms",
            "    }",
        ]
        return "\n".join(indent + line for line in lines)

    result, count = re.subn(r"(?m)^(?P<indent>[ \t]*)reverse_proxy capture:3000 \{$", upstream, caddyfile)
    if count != 1:
        raise ValueError("Expected one event capture route in the Caddyfile.")
    return result


def capture_retry_route(caddyfile: str, external_host: str) -> str:
    if caddyfile.count(STABLE_CHUNK_CACHE) != 1 or "@retryableV1" in caddyfile:
        raise ValueError("Expected a single place for the v1 capture retry route.")
    # Only a fully buffered request can be rewound after a disconnect. Leave stream and legacy requests alone.
    route = """
    @retryableV1 {
        method POST
        path /i/v1/analytics/events /i/v1/analytics/events/
        header PostHog-Attempt 1
        header_regexp requestId PostHog-Request-Id ^[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}$
        header_regexp boundedBatch Content-Length ^[1-9][0-9]{0,4}$
        not header Incremental *
    }
    handle @retryableV1 {
        reverse_proxy capture:3000
    }"""
    configured = capture_failover(upstream_headers(route, external_host=external_host), replay_v1=True)
    return caddyfile.replace(STABLE_CHUNK_CACHE, STABLE_CHUNK_CACHE + configured)


def capture_health_route(caddyfile: str) -> str:
    if caddyfile.count(STABLE_CHUNK_CACHE) != 1 or CAPTURE_HEALTH_PATH in caddyfile.replace(
        f"not path /_readyz {CAPTURE_HEALTH_PATH}", ""
    ):
        raise ValueError("Expected a unique route for the capture health check.")
    route = """
    handle /_capture_readyz {
        rewrite * /_readiness?
        reverse_proxy capture:3000 {
            method GET
            header_up -Cookie
            header_up -Authorization
            transport http {
                dial_timeout 750ms
                response_header_timeout 2s
            }
        }
    }"""
    return caddyfile.replace(STABLE_CHUNK_CACHE, route + STABLE_CHUNK_CACHE)


def upstream_headers(caddyfile: str, *, external_host: str | None) -> str:
    headers = [
        "header_up X-Forwarded-For {client_ip}",
        "header_up X-Real-IP {client_ip}",
        "header_up -Forwarded",
    ]
    if external_host is not None:
        headers.extend(
            [
                "header_up X-Forwarded-Proto https",
                "header_up X-Forwarded-Port 443",
                f"header_up X-Forwarded-Host {external_host}",
            ]
        )

    def upstream(match: re.Match[str]) -> str:
        indent = match["indent"]
        lines = [f"{indent}{match['proxy']} {{"]
        lines.extend(f"{indent}    {line}" for line in headers)
        if not match["block"]:
            lines.append(f"{indent}}}")
        return "\n".join(lines)

    routes = re.findall(r"(?m)^[ \t]*reverse_proxy(?:[ \t]|$)", caddyfile)
    result, rewritten = re.subn(
        r"(?m)^(?P<indent>[ \t]*)(?P<proxy>reverse_proxy(?:[ \t]+@\S+)?[ \t]+[^\s{}]+)(?P<block>[ \t]+\{)?[ \t]*$",
        upstream,
        caddyfile,
    )
    if not routes or rewritten != len(routes):
        raise ValueError("Expected one upstream per reverse_proxy line in the Compose Caddyfile.")
    return result

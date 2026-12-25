import json
import tempfile
from io import StringIO
from pathlib import Path

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.env_config import write_endpoints
from tools.self_managed_deploy.ingress import origin_status, trusted_networks
from tools.self_managed_deploy.operations import main
from tools.self_managed_deploy.renderer import render_multihost_compose
from tools.self_managed_deploy.test_env_config import CLUSTER
from tools.self_managed_deploy.test_renderer import ENDPOINTS, compose_config
from tools.self_managed_deploy.topology import render_topology_plan

ADDRESSES = {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}


class OriginHealthTest(unittest.TestCase):
    def setUp(self):
        self.services = {
            "proxy": {
                "ports": [{"host_ip": "10.20.0.21", "protocol": "tcp", "target": 80, "published": "80"}],
                "environment": {"CADDY_HOST": "http://posthog.example.com"},
            },
            "web": {"environment": {"SITE_URL": "https://posthog.example.com"}},
            "capture": {},
            "capture-standby": {},
        }
        self.client = self.enterContext(patch("tools.self_managed_deploy.ingress.http.client.HTTPConnection"))
        self.response = self.client.return_value.getresponse.return_value
        self.response.status = 200
        self.healthy = {"postgres": True, "cache": True, "frontend": True, "capture": True}
        self.response.read.return_value = json.dumps(self.healthy).encode()

    def test_rejects_public_or_unbound_addresses_and_wrong_domains_before_connecting(self):
        port = self.services["proxy"]["ports"][0]
        for address in ("0.0.0.0", "127.0.0.1", "169.254.169.254", "8.8.8.8", "::1", "example.com"):
            with self.subTest(address=address), self.assertRaises(ValueError):
                port["host_ip"] = address
                origin_status(self.services)
        port["host_ip"] = "10.20.0.21"
        self.services["web"]["environment"]["SITE_URL"] = "https://other.example.com"
        with self.assertRaises(ValueError):
            origin_status(self.services)
        self.client.assert_not_called()

    def test_http_failure_malformed_or_incomplete_results_cannot_mark_an_origin_ready(self):
        for code, data, error in (
            (200, b'{"postgres": true}', 1),
            (200, b"invalid", 1),
            (200, b" " * 4097, 1),
            (302, json.dumps(self.healthy).encode(), 1),
            (200, json.dumps({**self.healthy, "capture": 1}).encode(), 1),
            (503, json.dumps({**self.healthy, "capture": False}).encode(), 0),
            (200, json.dumps({**self.healthy, "cache": False}).encode(), 0),
        ):
            with self.subTest(code=code, data=data[:80]):
                self.response.status = code
                self.response.read.return_value = data
                metrics = origin_status(self.services)
                self.assertEqual(metrics["ok"], 0)
                self.assertEqual(metrics["http_status"], code)
                self.assertEqual(metrics["probe_error"], error)
        self.client.return_value.getresponse.side_effect = TimeoutError("private")
        self.assertEqual(origin_status(self.services)["probe_error"], 1)
        self.assertEqual(self.client.return_value.close.call_count, 8)

    def test_app_check_needs_a_healthy_standby_even_if_the_private_listener_is_ready(self):
        for health in ("healthy", "", "starting", "unhealthy"):
            rows = "\n".join(
                json.dumps(
                    {"Service": s, "State": "running", "Health": health if s == "capture-standby" else "healthy"}
                )
                for s in self.services
            )
            with (
                self.subTest(health=health),
                patch("tools.self_managed_deploy.operations.arp_capacity", return_value=None),
                patch(
                    "subprocess.run",
                    side_effect=[Mock(stdout=json.dumps({"services": self.services})), Mock(stdout=rows)],
                ) as run,
                patch("sys.stdout", new_callable=StringIO) as out,
                patch("sys.stderr", new_callable=StringIO),
            ):
                self.assertEqual(main(["app-check", "--compose", "app.json", "--prometheus"]), int(health != "healthy"))
                self.assertIn("posthog_cluster_origin_ok 1\n", out.getvalue())
                self.assertIn(
                    f"posthog_cluster_containers_capture_standby_ready {int(health == 'healthy')}\n", out.getvalue()
                )
                self.assertNotIn("example.com", out.getvalue())
                self.assertTrue(all("ps" in call.args[0] or "config" in call.args[0] for call in run.call_args_list))
                self.client.assert_called_with("10.20.0.21", 80, timeout=3, source_address=("10.20.0.21", 0))
                self.client.return_value.request.assert_called_with(
                    "GET", "/_readyz?role=origin", headers={"Host": "posthog.example.com"}
                )


class LoadBalancerTest(unittest.TestCase):
    def test_only_public_content_addressed_app_scripts_get_long_lived_caching(self):
        for mode in ("lb", "lb-source", "direct"):
            endpoints = dict(
                ENDPOINTS, app_addresses=ADDRESSES, trusted_proxy_cidrs=["10.21.0.24/32"] if mode == "lb" else []
            )
            with self.subTest(mode=mode):
                proxy = render_multihost_compose(compose_config(), endpoints, mode)["services"]["proxy"]
                body = proxy["environment"]["CADDYFILE"]
                self.assertEqual(body.count("header @stableChunks {"), 1)
                matcher = body.split("@stableChunks {", 1)[1].split("\n    }", 1)[0]
                self.assertIn("method GET HEAD", matcher)
                pattern = matcher.split("path_regexp stableChunks ", 1)[1].strip()
                for path in ("/static/index-S1234ABCD56.js", "/static/chunk-S0123456789.js"):
                    self.assertRegex(path, pattern)
                for path in (
                    "/static/array.js",
                    "/static/chunk-S1234ABCD5.js",
                    "/static/chunk-S0123456789.js.map",
                    "/static/chunk-S0123456789.css",
                    "/api/index-S1234ABCD56.js",
                    "/login",
                ):
                    self.assertNotRegex(path, pattern)
                header = body.split("header @stableChunks {", 1)[1].split("\n    }", 1)[0]
                self.assertIn("status 200 304", header)
                self.assertIn('header Cache-Control "max-age=3600, public"', header)
                self.assertIn('Cache-Control "max-age=604800, public, immutable"', header)

    def test_networks_use_unambiguous_canonical_cidrs(self):
        self.assertEqual(trusted_networks("10.20.2.1, 2001:db8::4"), ["10.20.2.1/32", "2001:db8::4/128"])
        for cidrs in (
            ["::/0"],
            ["0.0.0.0/0"],
            ["::ffff:192.0.2.1"],
            ["10.0.0.5/8"],
            ["192.0.2.1", "192.0.2.1/32"],
            ["fe80::1%eth0/128"],
            ["ff02::/16"],
            ["10.0.0.2\nhandle /"],
            [True],
            [42],
            [None],
            [{}],
        ):
            with self.subTest(cidrs=cidrs), tempfile.TemporaryDirectory() as directory:
                file = Path(directory) / "endpoints.json"
                with self.assertRaisesRegex(ValueError, "trusted proxy"):
                    write_endpoints(CLUSTER, "analytics.example.com", file, cidrs)
                self.assertFalse(file.exists())
                with self.assertRaisesRegex(ValueError, "trusted proxy"):
                    render_multihost_compose(compose_config(), dict(ENDPOINTS, trusted_proxy_cidrs=cidrs), "lb")

    def test_source_mode_only_binds_the_host_private_address_and_never_trusts_client_headers(self):
        endpoints = dict(ENDPOINTS, app_addresses=ADDRESSES, trusted_proxy_cidrs=[])
        for node, ip in ADDRESSES.items():
            with self.subTest(node=node):
                proxy = render_multihost_compose(compose_config(), endpoints, "lb-source", node_name=node)["services"][
                    "proxy"
                ]
                body = proxy["environment"]["CADDYFILE"]
                self.assertEqual(proxy["ports"], [f"{ip}:80:80"])
                self.assertNotIn("trusted_proxies", body)
                self.assertNotIn("@outsideIngress", body)
                self.assertIn("header_up X-Forwarded-Proto https", body)
                self.assertIn("header_up X-Forwarded-Host posthog.example.com", body)
        plan = render_topology_plan("lb-source")
        self.assertEqual(plan["ingress"]["client_ip"], "socket peer")
        self.assertEqual(plan["ingress"]["target_ports"], [80])
        self.assertEqual(plan["firewall"]["public_to_load_balancer"]["ports"], [443])

    def test_rejects_ambiguous_or_unbound_source_mode(self):
        for endpoints in (dict(ENDPOINTS, app_addresses=ADDRESSES), dict(ENDPOINTS, trusted_proxy_cidrs=[])):
            with self.assertRaisesRegex(ValueError, "lb-source"):
                render_multihost_compose(compose_config(), endpoints, "lb-source")

    def test_forwarded_mode_fixes_client_headers_on_each_upstream_and_restricts_origins(self):
        config = compose_config()
        config["services"]["proxy"]["environment"]["CADDYFILE"] = """{
}
localhost {
    handle /api/* {
        reverse_proxy web:8000
    }
    handle /livestream {
        reverse_proxy livestream:8080 {
            flush_interval -1
        }
    }
    handle /i {
        reverse_proxy capture:3000
    }
}"""
        endpoints = dict(ENDPOINTS, app_addresses=ADDRESSES, trusted_proxy_cidrs=["10.21.0.24", "10.21.0.28/32"])
        proxy = render_multihost_compose(config, endpoints, "lb")["services"]["proxy"]
        body = proxy["environment"]["CADDYFILE"]
        self.assertIn("not remote_ip 10.21.0.24/32 10.21.0.28/32", body)
        self.assertIn("not path /_readyz", body)
        self.assertIn("trusted_proxies_strict", body)
        self.assertIn("respond 403", body)
        self.assertIn("flush_interval -1", body)
        self.assertIn("handle_response @sessionUnavailable", body)
        self.assertEqual(body.count("reverse_proxy "), 5)
        for field in (
            "X-Forwarded-For {client_ip}",
            "X-Real-IP {client_ip}",
            "-Forwarded",
            "X-Forwarded-Proto https",
            "X-Forwarded-Port 443",
            "X-Forwarded-Host posthog.example.com",
        ):
            self.assertEqual(body.count(f"header_up {field}"), 5)

    def test_capture_standby_is_local_and_never_replays_submitted_events(self):
        config = compose_config()
        config["services"]["capture"] = {
            "image": "capture",
            "environment": {"CAPTURE_MODE": "events"},
            "build": {"context": "rust", "args": {"BIN": "capture"}},
        }
        env = config["services"]["proxy"]["environment"]
        env["CADDYFILE"] += "    reverse_proxy capture:3000\n    reverse_proxy replay-capture:3000\n"
        for mode in ("lb", "lb-source", "direct"):
            endpoints = dict(
                ENDPOINTS, app_addresses=ADDRESSES, trusted_proxy_cidrs=[] if mode != "lb" else ["10.21.0.24/32"]
            )
            with self.subTest(mode=mode):
                services = render_multihost_compose(config, endpoints, mode)["services"]
                body = services["proxy"]["environment"]["CADDYFILE"]
                self.assertEqual(
                    services["capture"].get("environment", {}).get("CAPTURE_DRAIN_FOR_PROXY"),
                    None if mode == "direct" else "true",
                )
                if mode == "direct":
                    self.assertNotIn("capture-standby", services)
                    self.assertNotIn("capture-standby", body)
                    continue
                self.assertEqual(services["capture-standby"], services["capture"])
                self.assertIn("http://127.0.0.1:3000/_readiness", services["capture-standby"]["healthcheck"]["test"])
                self.assertEqual(services["capture"]["stop_grace_period"], "75s")
                self.assertIsNot(services["capture-standby"], services["capture"])
                self.assertNotIn("X-Lab-Capture", body)
                self.assertIn("reverse_proxy capture:3000 capture-standby:3000 {", body)
                self.assertIn("reverse_proxy replay-capture:3000 {", body)
                self.assertEqual(body.count("lb_policy first"), 1)
                self.assertIn("health_uri /_readiness", body)
                self.assertIn("lb_retry_match method OPTIONS", body)
                self.assertIn("lb_retries 1", body)
                self.assertNotIn("lb_retry_match method POST", body)

    def test_unexpected_capture_routes_cannot_silently_disable_failover(self):
        config = compose_config()
        config["services"]["capture"] = {"image": "capture"}
        with self.assertRaisesRegex(ValueError, "one event capture route"):
            render_multihost_compose(config, ENDPOINTS, "lb")
        config["services"]["capture"]["ports"] = ["3000:3000"]
        with self.assertRaisesRegex(ValueError, "internal capture"):
            render_multihost_compose(config, ENDPOINTS, "lb")

    def test_rejects_incomplete_or_unsupported_caddy_routes(self):
        for route in (None, "", "reverse_proxy capture:3000 other:3000", "reverse_proxy capture:3000 # backend"):
            config = compose_config()
            env = config["services"]["proxy"]["environment"]
            if route is None:
                del env["CADDYFILE"]
            else:
                env["CADDYFILE"] = "{\n}\nlocalhost {\n    " + route + "\n}"
            with self.subTest(route=route), self.assertRaisesRegex(ValueError, "Caddyfile"):
                render_multihost_compose(config, ENDPOINTS, "lb")

    def test_does_not_silently_keep_the_old_address_if_the_caddy_template_changes(self):
        config = compose_config()
        config["services"]["proxy"]["environment"]["CADDYFILE"] = "localhost {\n    reverse_proxy web:8000\n}"
        with self.assertRaisesRegex(ValueError, "Caddyfile"):
            render_multihost_compose(config, ENDPOINTS, "lb")

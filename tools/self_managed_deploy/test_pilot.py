import tempfile
from pathlib import Path

import unittest

from tools.self_managed_deploy.pilot import APP_IMAGE, init_environment, prepare_pilot


def source_config():
    return {
        "services": {
            "web": {
                "build": {"context": "."},
                "volumes": [{"type": "bind", "source": "/missing", "target": "/compose"}],
                "environment": {"OBJECT_STORAGE_PUBLIC_ENDPOINT": "https://example.com", "SECRET_KEY": "fixture"},
            },
            "worker": {"command": ["./bin/docker-worker-celery", "--with-embedded-scheduler"]},
            "temporal-django-worker": {},
            "proxy": {"environment": {"CADDYFILE": ":80 {\n reverse_proxy web:8000\n}"}, "ports": ["80:80"]},
            "temporal": {"ports": ["7233:7233"]},
            "plugins": {"volumes": [{"type": "bind", "source": "/old", "target": "/share"}]},
        }
    }


class PilotTest(unittest.TestCase):
    def test_environment_is_private_and_cannot_be_replaced_by_reinitializing(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            init_environment(path)
            original = path.read_bytes()
            values = dict(line.split("=", 1) for line in original.decode().splitlines())
            self.assertTrue(values["OIDC_RSA_PRIVATE_KEY"].startswith("-----BEGIN "))
            self.assertIn("\n", values["OIDC_RSA_PRIVATE_KEY"].replace("\\n", "\n"))
            self.assertEqual(values["BATCH_EXPORTS_ENABLED"], "true")
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                init_environment(path)
            self.assertEqual(path.read_bytes(), original)

    def test_exposes_only_loopback_and_uses_same_prebuilt_image_for_every_django_process(self):
        config = source_config()
        prepare_pilot(config, Path("/pilot"))
        services = config["services"]
        self.assertEqual([v["ports"] for v in services.values() if "ports" in v], [["127.0.0.1:18080:443"]])
        self.assertIn("https://localhost {\n    tls internal", services["proxy"]["environment"]["CADDYFILE"])
        self.assertTrue(all("build" not in service for service in services.values()))
        for name in ("web", "worker", "temporal-django-worker"):
            service = services[name]
            self.assertEqual(service["image"], APP_IMAGE)
            self.assertEqual(service["pull_policy"], "never")
            self.assertEqual(service["environment"]["SITE_URL"], "https://localhost:18080")
            self.assertEqual(service["environment"]["SELF_MANAGED_EVENTS_SINGLE_WRITE"], "true")
            self.assertEqual(service["environment"]["SELF_MANAGED_LOCAL_FEATURES"], "true")
            self.assertEqual(service["environment"]["OPT_OUT_CAPTURE"], "1")
        self.assertEqual(services["web"]["environment"]["SECRET_KEY"], "fixture")
        self.assertEqual(services["web"]["environment"]["OBJECT_STORAGE_PUBLIC_ENDPOINT"], "https://localhost:18080")
        self.assertFalse(services["web"].get("volumes"))
        self.assertEqual(services["web"]["command"], ["./bin/docker-server"])
        self.assertIn("--with-embedded-scheduler", services["worker"]["command"])
        self.assertEqual(services["plugins"]["volumes"][0]["source"], "/pilot/share")

    def test_trusts_only_the_private_caddy_address_and_preserves_default_network(self):
        config = source_config()
        prepare_pilot(config, Path("/pilot"), ingress_network="10.100.2.0/29")
        services = config["services"]
        self.assertTrue(config["networks"]["ingress"]["internal"])
        self.assertEqual(config["networks"]["ingress"]["ipam"]["config"][0]["ip_range"], "10.100.2.4/30")
        self.assertEqual(services["proxy"]["networks"]["ingress"]["ipv4_address"], "10.100.2.2")
        caddy = services["proxy"]["environment"]["CADDYFILE"]
        self.assertIn("reverse_proxy web-ingress:8000", caddy)
        self.assertIn("@sessionRead {\n            method GET\n            path /api/users/@me/\n        }", caddy)
        self.assertIn("reverse_proxy @sessionRead web-ingress:8000 {", caddy)
        self.assertEqual(caddy.count("handle_response @sessionUnavailable"), 1)
        self.assertIn("@sessionUnavailable status 500 502 503 504", caddy)
        self.assertIn("header_up X-Forwarded-For {client_ip}", services["proxy"]["environment"]["CADDYFILE"])
        self.assertEqual(services["web"]["networks"]["ingress"]["aliases"], ["web-ingress"])
        self.assertIn("default", services["web"]["networks"])
        self.assertNotIn("networks", services["worker"])
        self.assertEqual(services["web"]["environment"]["TRUSTED_PROXIES"], "10.100.2.2")
        self.assertEqual(services["web"]["environment"]["TRUST_ALL_PROXIES"], "false")

    def test_invalid_ingress_subnets(self):
        for subnet in ("8.8.8.0/29", "10.0.0.0/8", "127.0.0.0/29", "0.0.0.0/0", "fd00::/64"):
            with self.subTest(subnet=subnet), self.assertRaises(ValueError):
                prepare_pilot(source_config(), Path("/pilot"), ingress_network=subnet)

    def test_host_networking_cannot_bypass_loopback_listener(self):
        config = source_config()
        config["services"]["web"]["network_mode"] = "host"
        with self.assertRaisesRegex(ValueError, "Host networking"):
            prepare_pilot(config, Path("/pilot"))

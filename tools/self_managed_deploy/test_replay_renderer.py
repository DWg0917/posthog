import json
import tempfile
from pathlib import Path

import unittest

from tools.self_managed_deploy.data_services import render_data_node_compose, replay_export_credentials
from tools.self_managed_deploy.env_config import write_endpoints
from tools.self_managed_deploy.renderer import render_multihost_compose
from tools.self_managed_deploy.replay_renderer import NETWORK, RENDERER, UPSTREAMS
from tools.self_managed_deploy.test_env_config import CLUSTER
from tools.self_managed_deploy.test_renderer import ENDPOINTS, compose_config


class ReplayRendererTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "endpoints.json"
            write_endpoints(CLUSTER, "posthog.example.com", output, ["10.20.0.30/32"])
            self.endpoints = json.loads(output.read_text())

    def app(self):
        config = compose_config()
        services = config["services"]
        services["plugins"] = {
            "image": "posthog-node",
            "environment": {
                "TEMPORAL_SECRET_KEY": "old",
                "CYCLOTRON_NODE_DATABASE_URL": "postgres://db/cyclotron_node",
                "REDIS_URL": "redis://redis7:6379/",
                "CDP_VALKEY_HOST": "valkey",
                "CDP_VALKEY_PORT": "6379",
                "KAFKA_HOSTS": "kafka:9092",
            },
        }
        services["recording-api"] = {"image": "posthog-node", "environment": {}}
        for name in ("recording-api", "temporal-django-worker"):
            services[name]["environment"]["RECORDING_API_JWT_SECRET"] = "example-jwt"
        return config

    def test_only_internal_renderer_and_three_dependencies_join_the_render_network(self):
        for host in ("app-1", "app-2"):
            with self.subTest(host=host):
                app = render_multihost_compose(self.app(), self.endpoints, "lb", host)
                self.assertTrue(app["networks"][NETWORK]["internal"])
                services = app["services"]
                self.assertEqual(
                    {k for k, s in services.items() if NETWORK in s.get("networks", {})}, {RENDERER, *UPSTREAMS}
                )
                renderer = services[RENDERER]
                self.assertEqual(set(renderer["networks"]), {NETWORK})
                self.assertNotIn("ports", renderer)
                self.assertTrue(renderer["read_only"])
                self.assertEqual(renderer["cap_drop"], ["ALL"])
                self.assertEqual(renderer["build"]["target"], "replay-renderer")
                self.assertIn("no-new-privileges:true", renderer["security_opt"])
                self.assertEqual(renderer["environment"]["HTTPS_PROXY"], "http://127.0.0.1:1")
                self.assertNotIn("RECORDING_API_JWT_SECRET", renderer["environment"])
                self.assertNotIn("SECRET_KEY", renderer["environment"])
                self.assertEqual(
                    renderer["environment"]["AWS_ACCESS_KEY_ID"], self.endpoints["replay_export_access_key_id"]
                )
                for name in (RENDERER, "plugins", "web", "worker", "celery-beat", "temporal-django-worker"):
                    self.assertEqual(
                        services[name]["environment"]["TEMPORAL_SECRET_KEY"],
                        "hex:" + self.endpoints["temporal_payload_key"],
                    )

    def test_storage_has_its_own_credential_without_temporal_access(self):
        data = render_data_node_compose(CLUSTER, "data-1", self.endpoints)
        storage = data["services"]["seaweedfs"]["environment"]
        self.assertEqual(storage["REPLAY_EXPORT_SECRET_ACCESS_KEY"], self.endpoints["replay_export_secret_access_key"])
        self.assertNotIn(self.endpoints["temporal_payload_key"], json.dumps(data))

    def test_incomplete_or_reused_keys_and_mismatched_recording_api_are_rejected(self):
        for name in ("replay_export_access_key_id", "replay_export_secret_access_key", "temporal_payload_key"):
            with self.subTest(missing=name), self.assertRaises(ValueError):
                replay_export_credentials({k: v for k, v in self.endpoints.items() if k != name})
            with self.subTest(reused=name), self.assertRaises(ValueError):
                replay_export_credentials({**self.endpoints, name: self.endpoints["object_storage_secret_access_key"]})
        config = self.app()
        config["services"]["recording-api"]["environment"]["RECORDING_API_JWT_SECRET"] = "other"
        with self.assertRaisesRegex(ValueError, "JWT"):
            render_multihost_compose(config, self.endpoints, "lb")

    def test_existing_deployments_keep_the_original_key_and_service_inventory(self):
        app = render_multihost_compose(self.app(), ENDPOINTS, "lb")
        self.assertNotIn(RENDERER, app["services"])
        self.assertEqual(app["services"]["plugins"]["environment"]["TEMPORAL_SECRET_KEY"], "old")

import io
import json
import tempfile
import subprocess
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy import config_release as release
from tools.self_managed_deploy.env_config import write_endpoints
from tools.self_managed_deploy.test_renderer import compose_config


class ConfigurationReleaseTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.directory = self.root / "output"
        self.cluster = Path(__file__).with_name("cluster.multi.example.json")
        self.endpoints = self.root / "endpoints.json"
        self.env = self.root / "app.env"
        self.env.write_text("POSTHOG_SECRET=synthetic-only")
        self.env.chmod(0o600)
        write_endpoints(json.loads(self.cluster.read_bytes()), "pilot.example.com", self.endpoints, ["10.20.0.30/32"])
        self.args = [
            "prepare",
            "--cluster",
            str(self.cluster),
            "--endpoints",
            str(self.endpoints),
            "--env-file",
            str(self.env),
            "--directory",
            str(self.directory),
            "--ingress",
            "lb",
        ]
        self.resolver = patch.object(release, "resolve_application", return_value=compose_config())
        self.resolve = self.resolver.start()
        services = self.resolve.return_value["services"]
        services["plugins"] = {
            "image": "posthog-node",
            "environment": {
                "CYCLOTRON_NODE_DATABASE_URL": "postgres://db/cyclotron_node",
                "CDP_VALKEY_HOST": "valkey",
                "CDP_VALKEY_PORT": "6379",
            },
        }
        services["recording-api"] = {
            "image": "recording-api",
            "environment": {"RECORDING_API_JWT_SECRET": "synthetic-recording-key"},
        }
        services["temporal-django-worker"]["environment"]["RECORDING_API_JWT_SECRET"] = "synthetic-recording-key"
        self.addCleanup(self.resolver.stop)
        self.preflight = patch.object(release, "_preflight")
        self.check = self.preflight.start()
        self.addCleanup(self.preflight.stop)

    def prepare(self):
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(release.main(self.args), 0)
        self.assertNotIn("synthetic", output.getvalue())
        return output.getvalue().split()[-1]

    def test_only_the_selected_node_and_receipt_are_required_on_the_target(self):
        digest = self.prepare()
        self.resolve.assert_called_once()
        self.assertEqual(self.check.call_count, 8)
        self.assertEqual(self.directory.stat().st_mode & 0o777, 0o700)
        self.assertTrue(all(p.stat().st_mode & 0o777 == 0o600 for p in self.directory.iterdir()))
        manifest = self.directory / release.MANIFEST
        self.assertEqual(
            set(json.loads(manifest.read_bytes())["nodes"]),
            {"app-1", "app-2", "data-1", "data-2", "data-3", "ch-4", "ch-5", "ch-6"},
        )
        target = self.root / "target"
        target.mkdir(mode=0o700)
        for name in ("ch-4.json", release.MANIFEST):
            (target / name).hardlink_to(self.directory / name)
        with patch.object(release, "local_addresses", return_value={"10.20.0.14"}):
            release.verify(target, digest, "ch-4", on_host=True)
        self.check.assert_called_with(target / "ch-4.json")
        with (
            patch.object(release, "local_addresses", return_value={"10.20.0.15"}),
            self.assertRaisesRegex(ValueError, "address"),
        ):
            release.verify(target, digest, "ch-4", on_host=True)
        with redirect_stderr(io.StringIO()):
            self.assertEqual(release.main(self.args), 2)
        self.resolve.assert_called_once()

    def test_rejects_swapped_files_forged_receipts_and_traversal_before_compose(self):
        digest = self.prepare()
        self.check.reset_mock()
        app = self.directory / "app-1.json"
        app.write_bytes((self.directory / "app-2.json").read_bytes())
        for node in ("app-1", "../app-2", "unknown"):
            with self.subTest(node=node), self.assertRaises(ValueError):
                release.verify(self.directory, digest, node, on_host=False)
        (self.directory / release.MANIFEST).write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "trusted digest"):
            release.verify(self.directory, digest, "app-2", on_host=False)
        self.check.assert_not_called()

    def test_preflight_failure_keeps_incomplete_files_private_without_publishing_a_manifest(self):
        self.check.side_effect = subprocess.CalledProcessError(1, ["docker"], stderr=b"synthetic-secret")
        with redirect_stderr(io.StringIO()) as err, redirect_stdout(io.StringIO()) as out:
            self.assertEqual(release.main(self.args), 1)
        self.assertNotIn("synthetic-secret", err.getvalue() + out.getvalue())
        self.assertFalse((self.directory / release.MANIFEST).exists())

    def test_rejects_shared_credentials_and_inconsistent_hosts(self):
        self.env.chmod(0o644)
        with redirect_stderr(io.StringIO()):
            self.assertEqual(release.main(self.args), 1)
            self.env.chmod(0o600)
            settings = json.loads(self.endpoints.read_bytes())
            settings["app_addresses"]["app-1"] = "10.20.0.99"
            self.endpoints.write_text(json.dumps(settings))
            self.assertEqual(release.main(self.args), 1)
        self.resolve.assert_not_called()
        self.assertFalse(self.directory.exists())

    def test_linux_address_check_accepts_only_active_global_ipv4_addresses(self):
        json_output = [
            {
                "addr_info": [
                    {"family": "inet", "scope": "host", "local": "127.0.0.1"},
                    {"family": "inet6", "scope": "global", "local": "::1"},
                    {"family": "inet", "scope": "global", "local": "10.20.0.21"},
                ]
            }
        ]
        with patch("subprocess.run", return_value=Mock(stdout=json.dumps(json_output))) as run:
            self.assertEqual(release.local_addresses(), {"10.20.0.21"})
        self.assertIn("up", run.call_args.args[0])

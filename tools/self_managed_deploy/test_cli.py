import os
import json
import tempfile
from pathlib import Path

import unittest
from unittest.mock import patch

from tools.self_managed_deploy.cli import main
from tools.self_managed_deploy.env_config import read_ai_config
from tools.self_managed_deploy.test_data_services import CLICKHOUSE_ENDPOINTS, CLUSTER
from tools.self_managed_deploy.test_renderer import ENDPOINTS


class RenderCommandTest(unittest.TestCase):
    def test_provider_key_requires_a_private_regular_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ai.json"
            config = {"provider": "qwen", "model": "example", "api_key": "synthetic"}
            path.write_text(json.dumps(config))
            path.chmod(0o644)
            with self.assertRaisesRegex(ValueError, "private AI"):
                read_ai_config(path)
            path.chmod(0o600)
            self.assertEqual(read_ai_config(path), config)
            for mode in ("enabled", "disabled"):
                explicit = {**config, "thinking": mode}
                path.write_text(json.dumps(explicit))
                self.assertEqual(read_ai_config(path), explicit)
            for mode in (True, None, "yes", {}, "", "Disabled"):
                path.write_text(json.dumps({**config, "thinking": mode}))
                with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, "thinking"):
                    read_ai_config(path)
            link = path.with_name("link.json")
            link.symlink_to(path)
            with self.assertRaises(OSError):
                read_ai_config(link)
            for value in (None, {"api_key": "synthetic"}, {**config, "endpoint": "https://example.com"}):
                path.write_text(json.dumps(value))
                with self.subTest(value=value), self.assertRaisesRegex(ValueError, "provider, model and api_key"):
                    read_ai_config(path)

    def test_writes_node_specific_data_compose_without_running_containers(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cluster_path = root / "cluster.json"
            endpoint_path = root / "endpoints.json"
            output_path = root / "data-2.json"
            cluster_path.write_text(json.dumps(CLUSTER))
            endpoint_path.write_text(json.dumps(CLICKHOUSE_ENDPOINTS))

            with patch("tools.self_managed_deploy.cli.subprocess.run") as run:
                result = main(
                    [
                        "render-data-node",
                        "--cluster",
                        str(cluster_path),
                        "--endpoints",
                        str(endpoint_path),
                        "--node",
                        "data-2",
                        "--output",
                        str(output_path),
                    ]
                )

            self.assertEqual(result, 0)
            run.assert_not_called()
            compose = json.loads(output_path.read_text())
            self.assertIn(
                "--advertise-kafka-addr=internal://10.20.0.12:9092",
                compose["services"]["redpanda"]["command"],
            )
            self.assertEqual(os.stat(output_path).st_mode & 0o777, 0o600)

    def test_writes_private_compose_json_without_running_containers(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            endpoint_path = root / "endpoints.json"
            output_path = root / "compose.json"
            endpoint_path.write_text(json.dumps(ENDPOINTS))
            resolved = {
                "services": {
                    "proxy": {"environment": {"CADDYFILE": "{\n}\nlocalhost {\n    reverse_proxy web:8000\n}"}}
                },
                "volumes": {},
            }

            with patch("tools.self_managed_deploy.cli.subprocess.run") as run:
                run.return_value.stdout = json.dumps(resolved)
                result = main(
                    [
                        "render",
                        "--endpoints",
                        str(endpoint_path),
                        "--ingress",
                        "direct",
                        "--node",
                        "app-1",
                        "--output",
                        str(output_path),
                    ]
                )

            self.assertEqual(result, 0)
            self.assertEqual(
                json.loads(output_path.read_text())["services"]["proxy"]["environment"]["CADDY_HOST"],
                "posthog.example.com, http://, https://",
            )
            self.assertEqual(os.stat(output_path).st_mode & 0o777, 0o600)
            args = run.call_args.args[0]
            self.assertEqual(args[2:5], ["-f", os.path.join(os.getcwd(), "docker-compose.hobby.yml"), "config"])
            self.assertNotIn("up", args)

    def test_refuses_to_overwrite_existing_output(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            endpoint_path = root / "endpoints.json"
            output_path = root / "compose.json"
            endpoint_path.write_text("{}")
            output_path.write_text("keep me")

            with patch("tools.self_managed_deploy.cli.subprocess.run") as run:
                result = main(
                    [
                        "render",
                        "--endpoints",
                        str(endpoint_path),
                        "--ingress",
                        "direct",
                        "--node",
                        "app-1",
                        "--output",
                        str(output_path),
                    ]
                )

            self.assertEqual(result, 2)
            self.assertEqual(output_path.read_text(), "keep me")
            run.assert_not_called()


if __name__ == "__main__":
    unittest.main()

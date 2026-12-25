import gzip
import json
import hashlib
import tempfile
import subprocess
from io import BytesIO, StringIO
from pathlib import Path

import unittest
from unittest.mock import patch

from tools.self_managed_deploy import image_bundle as bundle

APP = "private-posthog-app:local"
AI = "private-posthog-ai-gateway:local"
CACHE = "posthog-valkey-ha:8.1-sentinel"
TARGET = "linux/amd64"
APP_ID = "sha256:" + "a" * 64
AI_ID = "sha256:" + "b" * 64
IMAGES = {APP: APP_ID, AI: AI_ID}


class ImageBundleTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.directory = self.root / "distribution"
        self.compose = self.root / "app.json"
        self.compose.write_text(
            json.dumps(
                {
                    "services": {
                        "web": {
                            "image": APP,
                            "build": {"context": "/checkout"},
                            "environment": {"API_KEY": "test-only-key"},
                        },
                        "worker": {"image": APP},
                        "private-ai": {"image": AI},
                        "proxy": {"image": "caddy:2.11.9"},
                    }
                }
            )
        )
        self.compose.chmod(0o600)

    def pack_fixture(self) -> str:
        with (
            patch.object(bundle, "platform", return_value=TARGET),
            patch.object(bundle, "inventory", return_value=IMAGES),
            patch.object(bundle, "check_space"),
            patch.object(bundle.subprocess, "Popen") as launch,
        ):
            process = launch.return_value.__enter__.return_value
            process.stdout = BytesIO(b"image layers")
            process.wait.return_value = 0
            result = bundle.pack(sorted(IMAGES), self.directory, 12)
        launch.assert_called_once_with(
            ["docker", "image", "save", *sorted(IMAGES)],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        return result

    def test_collects_tagged_local_images_once_from_app_and_data_nodes(self):
        data = self.root / "data.json"
        data.write_text(json.dumps({"services": {"valkey": {"image": CACHE}}}))
        data.chmod(0o600)
        self.assertEqual(bundle.required_images([data, self.compose, self.compose]), sorted([APP, AI, CACHE]))

    def test_rejects_unknown_build_outputs_implicit_tags_and_non_private_files(self):
        for svc in [
            {"image": "private-posthog-app"},
            {"image": "registry.example.com/app:new", "build": {"context": "."}},
            {"image": "private-posthog-app:local\nextra"},
            {"build": {"context": "."}},
            {"image": "caddy:2.11.9"},
        ]:
            with self.subTest(service=svc), self.assertRaises(ValueError):
                self.compose.write_text(json.dumps({"services": {"web": svc}}))
                bundle.required_images([self.compose])
        self.compose.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "private"):
            bundle.required_images([self.compose])

    def test_bundle_contains_only_compressed_images_and_identity_manifest(self):
        expected = self.pack_fixture()
        self.assertEqual({f.name for f in self.directory.iterdir()}, {bundle.MANIFEST, bundle.ARCHIVE})
        for path in [self.directory, *self.directory.iterdir()]:
            self.assertFalse(path.stat().st_mode & 0o077)
        manifest = (self.directory / bundle.MANIFEST).read_bytes()
        archive = (self.directory / bundle.ARCHIVE).read_bytes()
        self.assertEqual(gzip.decompress(archive), b"image layers")
        self.assertEqual(hashlib.sha256(manifest).hexdigest(), expected)
        self.assertEqual(
            json.loads(manifest),
            {
                "version": 1,
                "platform": TARGET,
                "images": IMAGES,
                "archive_sha256": hashlib.sha256(archive).hexdigest(),
            },
        )
        with patch.object(bundle, "docker") as docker:
            bundle.verify([APP], self.directory, expected, install=False, reserve_gib=12)
            docker.assert_not_called()

    def test_refuses_extra_tag_collision_before_installing_a_missing_required_tag(self):
        expected = self.pack_fixture()

        def current(*args: str) -> str:
            return "" if args[-1] == AI else "sha256:" + "d" * 64

        with (
            patch.object(bundle, "platform", return_value=TARGET),
            patch.object(bundle, "docker", side_effect=current),
            patch.object(bundle, "run_with_reserve") as load,
            self.assertRaisesRegex(ValueError, "replace"),
        ):
            bundle.verify([AI], self.directory, expected, install=True, reserve_gib=12)
        load.assert_not_called()

    def test_installs_verified_archive_once_and_checks_all_tags_on_subsequent_install(self):
        expected = self.pack_fixture()
        installed = {}

        def install(cmd, paths, reserve, *, source):
            self.assertEqual(cmd, ["docker", "image", "load", "--quiet"])
            self.assertEqual((paths, reserve), ([self.root], 19))
            self.assertEqual(gzip.decompress(source.read()), b"image layers")
            installed.update(IMAGES)

        with (
            patch.object(bundle, "platform", return_value=TARGET),
            patch.object(bundle, "docker", side_effect=lambda *args: installed.get(args[-1], "")),
            patch.object(bundle, "run_with_reserve", side_effect=install) as load,
            patch.object(bundle, "build_filesystems", return_value=[self.root]),
            patch.object(bundle, "inventory", return_value=installed) as inspect,
        ):
            for _ in range(2):
                bundle.verify([APP], self.directory, expected, install=True, reserve_gib=19)
            load.assert_called_once()
            self.assertEqual(inspect.call_count, 2)
            inspect.assert_called_with(sorted(IMAGES), TARGET)

    def test_checks_builder_checksum_and_archive_before_contacting_docker(self):
        expected = self.pack_fixture()
        with patch.object(bundle, "docker") as docker:
            with self.assertRaisesRegex(ValueError, "checksum"):
                bundle.verify([APP], self.directory, "0" * 64, install=True, reserve_gib=12)
            with self.assertRaisesRegex(ValueError, "lacks images"):
                bundle.verify([CACHE], self.directory, expected, install=True, reserve_gib=12)
            (self.directory / bundle.ARCHIVE).write_bytes(b"incomplete")
            with self.assertRaisesRegex(ValueError, "incomplete"):
                bundle.verify([APP], self.directory, expected, install=True, reserve_gib=12)
            docker.assert_not_called()

    def test_refuses_invalid_host_platform_or_unexpected_imported_ids(self):
        expected = self.pack_fixture()
        with (
            patch.object(bundle, "platform", return_value="linux/arm64"),
            patch.object(bundle, "run_with_reserve") as load,
            self.assertRaisesRegex(ValueError, "different platforms"),
        ):
            bundle.verify([APP], self.directory, expected, install=True, reserve_gib=12)
        load.assert_not_called()
        with (
            patch.object(bundle, "platform", return_value=TARGET),
            patch.object(bundle, "docker", return_value=""),
            patch.object(bundle, "build_filesystems", return_value=[self.root]),
            patch.object(bundle, "run_with_reserve") as load,
            patch.object(bundle, "inventory", return_value={APP: APP_ID}),
            self.assertRaisesRegex(ValueError, "imported image IDs"),
        ):
            bundle.verify([APP], self.directory, expected, install=True, reserve_gib=12)
        load.assert_called_once()

    def test_refuses_shared_or_linked_archive(self):
        expected = self.pack_fixture()
        archive = self.directory / bundle.ARCHIVE
        archive.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "private"):
            bundle.verify([APP], self.directory, expected, install=False, reserve_gib=12)
        archive.chmod(0o600)
        moved = archive.rename(self.root / "moved")
        archive.symlink_to(moved)
        with self.assertRaisesRegex(ValueError, "private"):
            bundle.verify([APP], self.directory, expected, install=False, reserve_gib=12)

    def test_mid_export_disk_pressure_stops_exporter_and_removes_only_partial_output(self):
        with (
            patch.object(bundle, "platform", return_value=TARGET),
            patch.object(bundle, "inventory", return_value=IMAGES),
            patch.object(bundle, "check_space", side_effect=[None, ValueError("low disk")]),
            patch.object(bundle.subprocess, "Popen") as launch,
        ):
            process = launch.return_value.__enter__.return_value
            process.stdout = BytesIO(b"uncommitted layers")
            process.poll.return_value = None
            with self.assertRaisesRegex(ValueError, "low disk"):
                bundle.pack(sorted(IMAGES), self.directory, 12)
            process.kill.assert_called_once()
        self.assertFalse(self.directory.exists())
        self.assertTrue(self.compose.exists())

    def test_refuses_export_when_builder_retags_an_image_and_protects_existing_bundles(self):
        with (
            patch.object(bundle, "platform", return_value=TARGET),
            patch.object(bundle, "inventory", side_effect=[IMAGES, {APP: AI_ID, AI: AI_ID}, IMAGES]),
            patch.object(bundle, "check_space"),
            patch.object(bundle, "save_images", side_effect=lambda _, f, *args: f.write(b"compressed bytes")),
        ):
            with self.assertRaisesRegex(ValueError, "changed during export"):
                bundle.pack(sorted(IMAGES), self.directory, 12)
            self.assertFalse(self.directory.exists())
            self.directory.mkdir()
            marker = self.directory / "existing"
            marker.write_text("preserve")
            with self.assertRaises(FileExistsError):
                bundle.pack(sorted(IMAGES), self.directory, 12)
            self.assertEqual(marker.read_text(), "preserve")

    def test_failed_docker_inspection_does_not_print_service_secrets(self):
        error = subprocess.CalledProcessError(1, ["docker", "image", "inspect"], stderr="test-only-key")
        with (
            patch.object(bundle, "check_space"),
            patch.object(bundle, "docker", side_effect=error),
            patch.object(bundle.sys, "stderr", new_callable=StringIO) as stderr,
        ):
            result = bundle.main(["pack", "--compose", str(self.compose), "--directory", str(self.directory)])
        self.assertEqual(result, 1)
        self.assertNotIn("test-only-key", stderr.getvalue())
        self.assertFalse(self.directory.exists())

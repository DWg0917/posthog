import sys
import json
import hashlib
import tempfile
import subprocess
from io import BytesIO
from pathlib import Path

import unittest
from unittest.mock import patch

from tools.self_managed_deploy.restore_probe import (
    COHORT_TABLES,
    PG_TABLES,
    REPLICA_TABLES,
    Snapshot,
    copy_bounded,
    replay_snapshot,
    run_offline,
    validate_result,
)


class RestoreTest(unittest.TestCase):
    def test_limits_stream_size_before_filling_the_archive(self):
        output = BytesIO()
        command = [sys.executable, "-B", "-c", "import sys;sys.stdout.buffer.write(b'X'*70000)"]
        with self.assertRaisesRegex(RuntimeError, "size limit"):
            copy_bounded(command, output, limit=65536, timeout=5)
        self.assertLessEqual(len(output.getvalue()), 65536)
        output = BytesIO()
        self.assertEqual(copy_bounded(command, output, limit=70000, timeout=5), 70000)
        self.assertEqual(output.getvalue(), b"X" * 70000)

    def test_rejects_empty_truncated_or_stalled_backups(self):
        for body, error, timeout in [
            ("pass", RuntimeError, 5),
            ("print(1); raise SystemExit(2)", subprocess.CalledProcessError, 5),
            ("import time; time.sleep(10)", subprocess.TimeoutExpired, 0.2),
        ]:
            with self.subTest(body=body), self.assertRaises(error):
                copy_bounded([sys.executable, "-B", "-c", body], BytesIO(), limit=1024, timeout=timeout)

    def test_restores_are_offline_and_do_not_mount_data_volumes(self):
        for postgres in [True, False]:
            with self.subTest(postgres=postgres):
                image = "sha256:" + "f" * 64
                command = run_offline(["docker"], image, postgres)
                self.assertEqual(command[-1], image)
                self.assertEqual(command[command.index("--network") + 1], "none")
                self.assertEqual(command[command.index("--pull") + 1], "never")
                self.assertIn("--read-only", command)
                self.assertFalse({"--volumes-from", "--mount", "--volume", "-v", "--privileged"} & set(command))
        with self.assertRaises(ValueError):
            run_offline(["docker"], "postgres:latest", True)

    def test_cohort_restore_requires_progress_sweeps_and_membership_together(self):
        rows = [f"{table}|{i}|{'1' * 32}\n".encode() for i, table in enumerate(COHORT_TABLES)]
        snapshot = b"".join(rows)
        self.assertEqual(validate_result("behavioral_cohorts", snapshot, snapshot, postgres=True), 6)
        for partial in (b"".join(rows[:-1]), b"".join(reversed(rows))):
            with self.subTest(partial=partial), self.assertRaisesRegex(RuntimeError, "table verification"):
                validate_result("behavioral_cohorts", partial, partial, postgres=True)

    def test_table_checks_must_be_complete(self):
        baseline = b"".join(f"{name}|3|{'1' * 32}\n".encode() for name in PG_TABLES)
        self.assertEqual(validate_result("db", baseline, baseline, postgres=True), len(PG_TABLES) * 3)
        partial = baseline.split(b"\n", 1)[1]
        with self.assertRaises(RuntimeError):
            validate_result("db", partial, partial, postgres=True)

    def test_saved_snapshot_replays_only_verified_archives_offline(self):
        image = "sha256:" + "a" * 64
        fingerprint = b"synthetic fingerprint"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "backup"
            snapshot = Snapshot(path)
            with self.assertRaises(FileExistsError):
                Snapshot(path)
            snapshot.save("posthog", image, BytesIO(b"test"), fingerprint)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                snapshot.finish()
            self.assertFalse((path / "manifest.json").exists())
            for node in (2, 5):
                for table in REPLICA_TABLES:
                    snapshot.save(f"clickhouse-{node} {table}", image, BytesIO(b"test"), fingerprint)
            digest = snapshot.finish()
            self.assertEqual(path.stat().st_mode & 0o777, 0o700)
            self.assertTrue(all(f.stat().st_mode & 0o777 == 0o600 for f in path.iterdir()))
            with patch("tools.self_managed_deploy.restore_probe.fingerprint_output", return_value=fingerprint) as run:
                replay_snapshot(path, digest, sudo=False)
                self.assertEqual(run.call_count, 7)
                for call in run.call_args_list:
                    command = call.args[0]
                    self.assertEqual(command[command.index("--network") + 1], "none")
                    self.assertIn(image, command)
                    self.assertNotIn("compose", command)
                run.return_value = b"wrong output"
                with self.assertRaisesRegex(RuntimeError, "fingerprint"):
                    replay_snapshot(path, digest, sudo=False)
                run.reset_mock()
                with self.assertRaisesRegex(ValueError, "manifest"):
                    replay_snapshot(path, "e" * 64, sudo=False)
                archive = path / "posthog.dump"
                archive.write_bytes(b"oops")
                with self.assertRaisesRegex(ValueError, "archive"):
                    replay_snapshot(path, digest, sudo=False)
                archive.unlink()
                archive.symlink_to(next(path.glob("clickhouse*.dump")))
                with self.assertRaises(ValueError):
                    replay_snapshot(path, digest, sudo=False)
                manifest = path / "manifest.json"
                data = json.loads(manifest.read_bytes())
                data["archives"]["../other"] = data["archives"].pop("posthog")
                manifest.write_text(json.dumps(data))
                with self.assertRaisesRegex(ValueError, "incomplete"):
                    replay_snapshot(path, hashlib.sha256(manifest.read_bytes()).hexdigest(), sudo=False)
                run.assert_not_called()

    def test_count_alone_cannot_confirm_a_restore(self):
        rows = (b"A" * 64 + b"\n") * 2
        self.assertEqual(validate_result("events", rows, rows), 2)
        for actual in [b"", rows[:65], rows[:-2] + b"B\n"]:
            with self.subTest(length=len(actual)), self.assertRaises(RuntimeError):
                validate_result("events", rows, actual)
        for invalid in [b"", b"1234\n"]:
            with self.assertRaises(RuntimeError):
                validate_result("events", invalid, invalid)

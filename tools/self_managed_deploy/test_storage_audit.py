import json
import subprocess
from io import StringIO
from pathlib import Path

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.operations import run_operation
from tools.self_managed_deploy.storage_audit import _orphan_report, audit_storage

SNAPSHOT = "collected filer entries from a consistent store snapshot\ntotal 4 directories, 12 files"
READABLE = "total 1 directories, 1 files\nverified 1 files, error 0 files, pruned 0 entries"
EXTRA = (
    SNAPSHOT
    + """
dataNode:10.1.0.1:8084  volume:10  entries:2  orphan:1  50.00%  32B
Total   entries:3   orphan:1  33.33%  32B
This could be normal if multiple filers or no filers are used."""
)


def storage() -> Mock:
    cluster = Mock(hosts=("10.1.0.1", "10.1.0.2", "10.1.0.3"), compose=["docker", "compose"], suffix="")
    cluster.seaweedfs.return_value = {"ok": 1}

    def volumes(host, path):
        if host == cluster.hosts[2]:
            return {"Volumes": []}
        count = 2 if host == cluster.hosts[0] else 1
        return {
            "Volumes": [
                {
                    "Id": 10,
                    "Collection": "posthog-files",
                    "FileCount": count,
                    "DeleteCount": 0,
                    "Size": count * 32,
                    "ModifiedAtSecond": 100,
                    "CompactRevision": 0,
                }
            ]
        }

    cluster.http.side_effect = volumes
    return cluster


class StorageAuditTest(unittest.TestCase):
    def test_empty_report_accepts_explicit_zero_totals_only(self):
        total = "Total\t\tentries:9\torphan:0\t0.00%\t0B"
        report = f"{SNAPSHOT}\n{total}\nThis could be normal if multiple filers or no filers are used.\nno orphan data"
        self.assertEqual(_orphan_report(report), {})
        for invalid in (
            report.replace("orphan:0", "orphan:1"),
            report.replace("0.00%", "0.01%"),
            report.replace("0B", "3B"),
            report.replace("Total", "warning\nTotal"),
            EXTRA + "\nno orphan data",
        ):
            with self.assertRaisesRegex(ValueError, "conflicts"):
                _orphan_report(invalid)

    @patch("tools.self_managed_deploy.storage_audit.subprocess.run")
    def test_single_copy_requires_explicit_compact_placement(self, run):
        cluster = storage()
        cluster.hosts = ("10.1.0.1",)
        cluster.http.side_effect = None
        cluster.http.return_value = storage().http("10.1.0.1", "")
        with self.assertRaisesRegex(ValueError, "two copies"):
            audit_storage(cluster, "posthog-files")
        cluster.storage_copies = 1
        run.side_effect = [Mock(stdout=value) for value in (READABLE, SNAPSHOT, SNAPSHOT + "\nno orphan data")]
        self.assertEqual(audit_storage(cluster, "posthog-files")["verified_files"], 1)

    @patch("tools.self_managed_deploy.storage_audit.subprocess.run")
    def test_known_difference_needs_matching_volume_host_count_and_bytes(self, run):
        run.side_effect = [Mock(stdout=value) for value in (READABLE, SNAPSHOT, EXTRA)]
        report = audit_storage(storage(), "posthog-files")
        self.assertEqual(
            report,
            {
                "ok": 1,
                "verified_files": 1,
                "volumes": 1,
                "replica_stat_mismatches": 1,
                "unexplained_mismatches": 0,
                "orphan_copies": 1,
                "orphan_bytes": 32,
            },
        )
        scripts = [item.kwargs["input"] for item in run.call_args_list]
        self.assertEqual(
            scripts,
            [
                "fs.verify -concurrency=2 /buckets/posthog-files\n",
                "lock\nvolume.fsck -collection=posthog-files -findMissingChunksInFiler -verifyNeedles\nunlock\n",
                "lock\nvolume.fsck -collection=posthog-files -cutoffTimeAgo=15m\nunlock\n",
            ],
        )

    @patch("tools.self_managed_deploy.storage_audit._shell")
    def test_cannot_explain_a_different_copy_or_byte_count(self, shell):
        for output in (
            EXTRA.replace("10.1.0.1", "10.1.0.2"),
            EXTRA.replace("32B", "25B"),
            SNAPSHOT + "\nno orphan data",
        ):
            with self.subTest(output=output):
                shell.side_effect = [READABLE, SNAPSHOT, output]
                result = audit_storage(storage(), "posthog-files")
                self.assertEqual((result["ok"], result["unexplained_mismatches"]), (0, 1))

    @patch("tools.self_managed_deploy.storage_audit._shell")
    def test_partial_or_inconsistent_scans_fail_closed(self, shell):
        for files, references, orphans in (
            (READABLE.replace("error 0", "error 1"), SNAPSHOT, EXTRA),
            (READABLE, SNAPSHOT + "\nmissing file", EXTRA),
            (READABLE, "", EXTRA),
            (READABLE, SNAPSHOT, EXTRA.replace("volume:10", "volume:11")),
            (READABLE, SNAPSHOT, EXTRA.replace("entries:3", "entries:3 orphan:3")),
            (READABLE, SNAPSHOT, EXTRA.replace("dataNode:", "WARNING: unknown\ndataNode:")),
            (READABLE, SNAPSHOT, EXTRA.split("Total")[0]),
        ):
            with self.subTest(files=files, refs=references, orphans=orphans), self.assertRaises(ValueError):
                shell.side_effect = [files, references, orphans]
                audit_storage(storage(), "posthog-files")

    @patch("tools.self_managed_deploy.storage_audit._shell")
    def test_missing_copy_and_concurrent_writes_are_never_classified_as_orphans(self, shell):
        cluster = storage()
        rows = [cluster.http(host, "8084/status") for host in cluster.hosts]
        cluster.http.side_effect = [rows[0], rows[2], rows[2]]
        with self.assertRaisesRegex(ValueError, "two copies"):
            audit_storage(cluster, "posthog-files")
        shell.assert_not_called()
        shell.side_effect = [READABLE, SNAPSHOT, EXTRA]
        changed = json.loads(json.dumps(rows))
        changed[0]["Volumes"][0]["ModifiedAtSecond"] += 1
        cluster.http.side_effect = [*rows, *changed]
        with self.assertRaisesRegex(ValueError, "changed"):
            audit_storage(cluster, "posthog-files")

    @patch("tools.self_managed_deploy.operations.subprocess.run")
    def test_rejects_commands_and_paths_in_bucket_names_before_compose(self, run):
        for bucket in (None, "unknown", "posthog/../posthog-files", "posthog-files\nunlock"):
            with self.subTest(bucket=bucket), patch("sys.stderr", new_callable=StringIO):
                self.assertEqual(run_operation("storage-audit", Path("data.json"), bucket=bucket), 2)
        run.assert_not_called()

    def test_cli_never_logs_raw_storage_errors(self):
        with (
            patch("tools.self_managed_deploy.operations.ClusterChecks"),
            patch("tools.self_managed_deploy.operations.subprocess.run", return_value=Mock(stdout='{"services":{}}')),
            patch(
                "tools.self_managed_deploy.operations.audit_storage",
                side_effect=subprocess.CalledProcessError(1, ["command"], stderr="private path"),
            ),
            patch("sys.stderr", new_callable=StringIO) as errors,
        ):
            self.assertEqual(run_operation("storage-audit", Path("data.json"), bucket="posthog-files"), 1)
            self.assertNotIn("private", errors.getvalue())

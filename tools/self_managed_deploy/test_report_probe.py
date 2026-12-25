import subprocess

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy import report_probe
from tools.self_managed_deploy.browserless_lab import check_isolation
from tools.self_managed_deploy.replay_probe import signed_path
from tools.self_managed_deploy.test_replay_probe import location, response


class ReportTest(unittest.TestCase):
    def test_rejects_unsafe_browser_topology(self):
        name = "second-browserless"
        project = "posthog-app-lab"
        net = f"{project}_{name}"
        browser = {
            "Id": "browser",
            "Config": {"Labels": {"com.docker.compose.project": project, "com.docker.compose.service": name}},
            "State": {"Running": True},
            "HostConfig": {"Privileged": False, "PortBindings": {}},
            "Mounts": [],
            "NetworkSettings": {"Networks": {net: {}}},
        }
        network = {"Name": net, "Internal": True, "Containers": {"lb": {}, "browser": {}}}
        check_isolation(name, browser, network, "lb")
        for change in [
            {"Mounts": [{"Destination": "/home"}]},
            {"NetworkSettings": {"Networks": {net: {}, "default": {}}}},
            {"HostConfig": {"Privileged": True, "PortBindings": {}}},
            {"HostConfig": {"Privileged": False, "PortBindings": {"3000/tcp": []}}},
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_isolation(name, browser | change, network, "lb")
        for change in [{"Internal": False}, {"Containers": {"browser": {}}}, {"Name": "other"}]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_isolation(name, browser, network | change, "lb")

    @patch("tools.self_managed_deploy.replay_probe.time.time", return_value=1735689604)
    def test_reports_require_the_exact_project_asset_and_uuid_object_name(self, _clock):
        filename = "00000000-0000-4000-8000-000000000001"
        url = location("pdf").replace("abc-123.pdf", filename)
        self.assertIn(filename, signed_path(url, 7, 12, "pdf"))
        for bad in [
            url.replace(filename, "other"),
            url.replace("team-7", "team-8"),
            url.replace("/pdf/", "/png/"),
            url.replace(filename, filename + ".pdf"),
        ]:
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                signed_path(bad, 7, 12, "pdf")

    def test_report_checks_abort_and_archive_only_the_created_items(self):
        pilot = Mock(is_cluster_lab=True)

        def request(path, body, *, method=None):
            if method == "PATCH":
                return response(200)
            return response(201, id=4 if "dashboards" in path else 8, name=body["name"])

        pilot.request.side_effect = request
        with (
            patch.object(report_probe, "render_asset", return_value=b"sample") as render,
            patch.object(report_probe, "check_content", side_effect=[None, RuntimeError("empty PNG")]),
            self.assertRaisesRegex(RuntimeError, "empty PNG"),
        ):
            report_probe.verify_reports(pilot, 7, sudo=False)
        self.assertEqual(
            [call.args[2:] for call in render.call_args_list], [("pdf", {"dashboard": 4}), ("png", {"insight": 8})]
        )
        archived = [call.args for call in pilot.request.call_args_list if call.kwargs.get("method") == "PATCH"]
        self.assertEqual(
            archived,
            [("/api/projects/7/insights/8/", {"deleted": True}), ("/api/projects/7/dashboards/4/", {"deleted": True})],
        )

    def test_never_archives_a_response_for_an_unrelated_dashboard(self):
        pilot = Mock(is_cluster_lab=True)
        pilot.request.return_value = response(201, id=1, name="other dashboard")
        with self.assertRaises(RuntimeError):
            report_probe.verify_reports(pilot, 7, sudo=False)
        pilot.request.assert_called_once()

    @patch.object(report_probe.subprocess, "run")
    def test_offline_report_decoder_runs_unprivileged_and_rejects_corruption(self, run):
        run.return_value = subprocess.CompletedProcess([], 1, stdout=b"")
        with self.assertRaises(RuntimeError):
            report_probe.check_content(b"invalid", "pdf", "report", sudo=True)
        args = run.call_args.args[0]
        self.assertEqual(args[args.index("--network") + 1], "none")
        self.assertEqual(args[args.index("--user") + 1], "10001:10001")
        self.assertIn("--read-only", args)
        self.assertIn("--cap-drop=ALL", args)

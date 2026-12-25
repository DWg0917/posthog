import json
import tempfile
import ipaddress
import subprocess
from dataclasses import replace
from pathlib import Path

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.rollout import (
    IMAGE,
    ORIGINAL,
    Release,
    Rollout,
    RolloutError,
    config_hash,
    main,
    repoint,
)

OLD = "sha256:" + "a" * 64
NEW = "sha256:" + "b" * 64
ADDRESS = "10.20.0.6"


def proxy():
    def route(target):
        return {"handler": "reverse_proxy", "upstreams": [{"dial": target}]}

    return {
        "routes": [route(ORIGINAL), {"subroute": [route(ORIGINAL), route(ORIGINAL)]}, route("capture:3000")],
        "note": ORIGINAL,
    }


class RolloutTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "app.json"
        self.path.write_text("{}")
        self.path.chmod(0o600)
        self.app = Rollout(self.path, second=False, sudo=False, drain_seconds=5)
        self.app.subnet = ipaddress.IPv4Network("10.20.0.0/29")
        self.active = proxy()
        self.steps = []
        self.tag = NEW
        self.release = Release("c" * 32, OLD, NEW, config_hash({}), config_hash(proxy()), "")
        self.app.load = Mock(return_value={})
        self.app.original = Mock(side_effect=proxy)
        self.app.live = Mock(side_effect=lambda: self.active)
        self.app.start = Mock(return_value=ADDRESS)
        self.app.ready = Mock()
        self.app.temporary = Mock(return_value={"Id": "temporary"})
        self.app.temporary_address = Mock(return_value=ADDRESS)
        self.app.dc = Mock(side_effect=self.compose)
        self.app.run = Mock(side_effect=self.docker)
        self.app.verify = Mock()
        self.app.image = Mock(side_effect=lambda name: self.tag if name == IMAGE else OLD)
        sleeper = patch("tools.self_managed_deploy.rollout.time.sleep")
        self.sleep = sleeper.start()
        self.addCleanup(sleeper.stop)

    def compose(self, *args, data=None, **kwargs):
        if args[0] == "up":
            self.assertEqual(self.active, repoint(proxy(), ADDRESS))
            self.assertIn("--no-build", args)
            self.assertIn("--no-deps", args)
            self.assertEqual(args[-4:], tuple(self.app.services))
            self.steps.append(self.tag)
        else:
            self.assertEqual(args, ("exec", "-T", "proxy", "caddy", "reload", "--config", "-"))
            self.active = json.loads(data)
            self.steps.append("primary" if self.active == proxy() else "temporary")

    def docker(self, *args, **kwargs):
        if args[1] == "stop":
            self.assertEqual(args[-1], "temporary")
            self.assertEqual(self.active, proxy())
            self.steps.append("stop")
        else:
            self.assertEqual(args, ("docker", "image", "tag", OLD, IMAGE))
            self.tag = OLD

    def test_repoint_only_changes_the_three_web_upstreams(self):
        changed = repoint(self.active, ADDRESS)
        self.assertEqual(self.active, proxy())
        self.assertEqual(changed["note"], ORIGINAL)
        self.assertEqual(changed["routes"][-1], proxy()["routes"][-1])
        self.assertEqual(json.dumps(changed).count(f"{ADDRESS}:8000"), 3)
        with self.assertRaises(RolloutError):
            repoint(changed, ADDRESS)

    def test_success_drains_both_transitions_and_restores_routes_before_removing_the_standby(self):
        self.app.apply(self.release)
        self.assertEqual(self.steps, ["temporary", NEW, "primary", "stop"])
        self.app.verify.assert_called_once_with(NEW)
        self.assertEqual(self.sleep.call_count, 2)
        self.assertFalse(self.app.state.exists())

    def test_app_failure_rolls_back_all_four_services_while_temporary_web_serves_requests(self):
        self.app.verify.side_effect = [RolloutError("restarted"), None]
        with self.assertRaisesRegex(RolloutError, "restarted"):
            self.app.apply(self.release)
        self.assertEqual(self.steps, ["temporary", NEW, OLD, "primary", "stop"])
        self.assertEqual(self.tag, OLD)
        self.assertFalse(self.app.state.exists())

    def test_staging_failure_leaves_current_services_running(self):
        self.app.start.side_effect = subprocess.TimeoutExpired("docker", 5)
        with self.assertRaises(subprocess.TimeoutExpired):
            self.app.apply(self.release)
        self.assertEqual(self.steps, ["stop"])
        self.app.verify.assert_not_called()
        self.assertFalse(self.app.state.exists())

    def test_failed_rollback_preserves_temporary_process_until_recovery(self):
        self.app.verify.side_effect = [RolloutError("candidate failed"), RolloutError("original failed"), None]
        with self.assertRaisesRegex(RolloutError, "original failed"):
            self.app.apply(self.release)
        self.assertEqual(self.steps, ["temporary", NEW, OLD])
        self.assertEqual(self.app.state.stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads(self.app.state.read_text())["phase"], "replacing")
        self.app.recover()
        self.assertEqual(self.steps[-3:], [OLD, "primary", "stop"])
        self.assertFalse(self.app.state.exists())

    def test_interrupted_switch_needs_no_service_replacement(self):
        self.app.save(replace(self.release, phase="switching", address=ADDRESS))
        self.active = repoint(proxy(), ADDRESS)
        self.app.recover()
        self.assertEqual(self.steps, ["primary", "stop"])

    def test_recovery_rejects_another_stack_config_change_or_concurrent_build(self):
        for change in ("stack", "manifest", "caddy", "tag"):
            with self.subTest(change=change):
                self.active = repoint(proxy(), ADDRESS)
                self.app.save(
                    replace(
                        self.release, phase="replacing", address=ADDRESS, prefix="second-" if change == "stack" else ""
                    )
                )
                self.app.load.return_value = {"changed": True} if change == "manifest" else {}
                if change == "caddy":
                    self.active["extra"] = True
                self.tag = "sha256:" + "e" * 64 if change == "tag" else NEW
                with self.assertRaises(RolloutError):
                    self.app.recover()
                self.assertEqual(self.steps, [])
                self.assertTrue(self.app.state.exists())

    def test_dry_run_is_read_only_and_same_image_does_not_restart_by_default(self):
        with patch.object(Rollout, "plan", return_value=self.release) as plan, patch.object(Rollout, "apply") as apply:
            args = ["--compose", str(self.path)]
            self.assertEqual(main(args), 0)
            plan.return_value = replace(self.release, candidate=OLD)
            self.assertEqual(main([*args, "--apply"]), 0)
            apply.assert_not_called()
            self.assertEqual(main([*args, "--apply", "--recreate"]), 0)
            apply.assert_called_once_with(plan.return_value)

    def test_unsafe_manifest_and_interrupted_release_stop_before_spawn(self):
        with patch.object(Rollout, "plan") as plan:
            self.path.chmod(0o644)
            self.assertEqual(main(["--compose", str(self.path)]), 1)
            self.path.chmod(0o600)
            self.app.save(self.release)
            self.assertEqual(main(["--compose", str(self.path), "--apply"]), 1)
            plan.assert_not_called()

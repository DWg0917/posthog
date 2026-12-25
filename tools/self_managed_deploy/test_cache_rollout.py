import tempfile
from copy import deepcopy
from pathlib import Path

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.cache_rollout import CACHES, ORIGINS, CacheRollout, drain_lab, route_to_peer
from tools.self_managed_deploy.compose_config import REVISION_LABEL
from tools.self_managed_deploy.rollout import Rollout, RolloutError


class CacheRolloutTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "app.json"
        self.path.write_text("{}")
        self.path.chmod(0o600)
        self.host = Rollout(self.path, second=False, sudo=False, drain_seconds=5)
        self.host.project = "posthog-app-1"
        self.names = [f"{cache}-router" for cache in CACHES]
        services = {
            f"{cache}-router": {
                "image": "haproxy:3.2.27-alpine",
                "networks": {"default": None},
                "healthcheck": {"test": ["CMD", "wget"]},
                "configs": [{"source": cache + "-haproxy"}, {"source": "redis-election"}],
                "labels": {REVISION_LABEL: "target"},
            }
            for cache in CACHES
        }
        self.config = {"services": services}
        self.host.load = Mock(side_effect=lambda: deepcopy(self.config))
        self.host.running = Mock()
        self.host.image = Mock(return_value="image")
        self.host.dc = Mock(side_effect=self.compose)
        self.rows = {name: self.container(name) for name in self.names}
        self.host.inspect = Mock(side_effect=self.rows.__getitem__)
        self.updates = []
        self.rollout = CacheRollout(self.host)

    def container(self, name):
        return {
            "Id": name,
            "Image": "image",
            "Config": {
                "Labels": {
                    "com.docker.compose.project": self.host.project,
                    "com.docker.compose.service": name,
                    "com.docker.compose.config-hash": "new",
                    REVISION_LABEL: "target",
                }
            },
            "State": {"Running": True, "Health": {"Status": "healthy"}},
            "RestartCount": 0,
        }

    def compose(self, *args, **kwargs):
        if args[0] == "config":
            return "\n".join(name + " new" for name in self.names)
        if args[0] == "ps":
            return "\n".join(self.rows)
        self.assertEqual(args[0], "up")
        self.assertIn("--no-deps", args)
        self.assertIn("--wait", args)
        self.assertIn("--no-build", args)
        self.assertNotIn("flags-redis-router", args)
        self.assertNotIn("valkey-router", args)
        name = self.names[0]
        self.updates.append((args[args.index("--scale") + 1], "--no-recreate" in args))
        if f"{name}=1" in args:
            self.rows.pop("replacement")
        elif "--no-recreate" in args:
            self.rows["candidate"] = dict(self.container(name), Id="candidate")
        else:
            self.rows.pop(name)
            self.rows["replacement"] = dict(self.container(name), Id="replacement")
        return ""

    def stale(self):
        self.rows[self.names[0]]["Config"]["Labels"][REVISION_LABEL] = "previous"

    def test_overlaps_only_changed_router_and_preserves_candidate(self):
        self.stale()
        self.rollout.run(apply=False)
        self.assertEqual(self.updates, [])
        self.rollout.run(apply=True)
        self.assertEqual(self.updates, [("redis-router=2", True), ("redis-router=2", False), ("redis-router=1", True)])
        self.assertEqual(self.rollout.inventory()["redis-router"], {"candidate": True})
        self.rollout.run(apply=True)
        self.assertEqual(len(self.updates), 3)

    def test_does_not_replace_if_old_instance_disappears_before_candidate_is_ready(self):
        self.stale()
        expanded = self.rollout.inventory()
        expanded["redis-router"] = {"another": True, "candidate": True}
        with patch.object(self.rollout, "resize", return_value=expanded) as resize:
            with self.assertRaisesRegex(RolloutError, "candidate"):
                self.rollout.run(apply=True)
            resize.assert_called_once_with(["redis-router"], 2, preserve=True)

    def test_stops_before_scaling_down_when_both_instances_changed(self):
        self.stale()
        expanded = self.rollout.inventory()
        expanded["redis-router"]["candidate"] = True
        replaced = deepcopy(expanded)
        replaced["redis-router"] = {"other": True, "different": True}
        with patch.object(self.rollout, "resize", side_effect=[expanded, replaced]) as resize:
            with self.assertRaisesRegex(RolloutError, "continuous"):
                self.rollout.run(apply=True)
            self.assertEqual(resize.call_count, 2)

    def test_fail_closed_before_first_write(self):
        for value in ("foreign", "wrong image", "unhealthy", "restarted", "missing", "manifest"):
            with self.subTest(condition=value):
                self.rows = {name: self.container(name) for name in self.names}
                self.host.inspect.side_effect = self.rows.__getitem__
                self.stale()
                item = self.rows["redis-router"]
                if value == "foreign":
                    item["Config"]["Labels"]["com.docker.compose.project"] = "other"
                elif value == "wrong image":
                    item["Image"] = "other"
                elif value == "unhealthy":
                    item["State"]["Health"]["Status"] = "unhealthy"
                elif value == "restarted":
                    item["RestartCount"] = 1
                elif value == "missing":
                    self.rows.pop("valkey-router")
                else:
                    self.config["services"]["redis-router"]["ports"] = ["6379:6379"]
                with self.assertRaises(RolloutError):
                    self.rollout.run(apply=True)
                self.assertEqual(self.updates, [])

    def test_rejects_unsafe_target_and_concurrent_application_release(self):
        for field in ("ports", "volumes", "network_mode", "privileged", "cap_add", "devices"):
            with self.subTest(field=field):
                with patch.dict(self.config["services"]["redis-router"], {field: True}):
                    with self.assertRaisesRegex(RolloutError, "scalable"):
                        CacheRollout(self.host)
        with self.host.locked_manifest():
            with self.assertRaises(BlockingIOError), self.host.locked_manifest():
                self.fail("Concurrent access should be rejected.")

    @patch("tools.self_managed_deploy.cache_rollout.time.sleep")
    @patch("tools.self_managed_deploy.cache_rollout.Rollout")
    def test_interrupted_lab_update_keeps_the_peer_until_resume(self, factory, sleep):
        edge = factory.return_value
        original = {"route": [{"upstreams": [{"dial": name} for name in ORIGINS]}]}
        self.host.project = "posthog-app-lab3"
        self.rows.update({name: self.container(name) for name in self.names})
        self.config["services"].update({"lab-lb": {}, "second-web": {}})
        self.rollout = CacheRollout(self.host)
        edge.original.return_value = original
        edge.live.return_value = original

        def switch(before, after):
            self.assertEqual(edge.live.return_value, before)
            edge.live.return_value = after

        edge.switch.side_effect = switch
        with self.assertLogs("tools.self_managed_deploy.cache_rollout", level="ERROR"), self.assertRaises(TimeoutError):
            with drain_lab(self.host, self.config, apply=True):
                raise TimeoutError
        self.assertEqual(edge.live.return_value, {"route": [{"upstreams": [{"dial": "second-origin:80"}]}]})
        self.rollout.run(apply=False)
        self.assertEqual(edge.switch.call_count, 1)
        self.rollout.run(apply=True)
        self.assertEqual(edge.live.return_value, original)
        self.assertEqual(edge.switch.call_count, 2)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(route_to_peer(original, second=True)["route"][0]["upstreams"], [{"dial": "app-origin:80"}])
        self.assertEqual(self.updates, [])

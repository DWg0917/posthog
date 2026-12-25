import json
import base64
from threading import Event
from uuid import uuid4

import unittest
from unittest.mock import Mock

from tools.self_managed_deploy.cluster_health import ClusterChecks
from tools.self_managed_deploy.data_host_probe import DataHostProbe
from tools.self_managed_deploy.personhog_health import read_session


def encoded(value):
    return base64.b64encode(value.encode()).decode()


class TestPersonHogHealth(unittest.TestCase):
    def setUp(self):
        self.records = {
            "assignments": {"0": ({"partition": 0, "status": "Active", "owner": "personhog-leader-app-1"}, 0)},
            "pods": {
                name: ({"pod_name": name, "status": "Ready"}, lease)
                for name, lease in (("personhog-leader-app-1", 101), ("personhog-leader-app-2", 102))
            },
            "routers": {
                "router-app-1": ({"router_name": "router-app-1"}, 201),
                "router-app-2": ({"router_name": "router-app-2"}, 202),
            },
        }
        self.calls = []

    def execute(self, service, *args):
        self.assertEqual(service, "etcd")
        self.assertEqual(args[:3], ("etcdctl", "--endpoints=http://127.0.0.1:2379", "get"))
        path = args[3].split("/")[2]
        self.calls.append(path)
        self.assertIn("--rev=0" if path == "assignments" else "--rev=47", args)
        rows = [
            {"key": encoded(args[3] + name), "value": encoded(json.dumps(value)), "lease": str(lease)}
            for name, (value, lease) in self.records[path].items()
        ]
        return json.dumps({"header": {"revision": 47 if path == "assignments" else 58}, "kvs": rows})

    def test_both_hosts_read_the_same_version_until_transition_ends(self):
        probe = DataHostProbe.__new__(DataHostProbe)
        value = uuid4()
        person = {"person": 1, "version": 7}
        probe.app = Mock()
        probe.app.person.return_value = person
        with probe.strong_reads(value, person):
            pass
        calls = probe.app.person.call_args_list
        self.assertEqual({call.args[0] for call in calls}, {"app-1", "app-2"})
        self.assertTrue(all(call.args[1] == value and call.kwargs == {"write": False} for call in calls))

    def test_one_stale_or_failed_strong_read_fails_even_after_recovery(self):
        person = {"person": 1, "version": 7}

        def check_failure(result):
            probe = DataHostProbe.__new__(DataHostProbe)
            probe.app = Mock()
            failed, recovered = Event(), Event()

            def read(host, value, *, write):
                if host == "app-1" and not failed.is_set():
                    failed.set()
                    if isinstance(result, Exception):
                        raise result
                    return result
                if host == "app-1":
                    recovered.set()
                return person

            probe.app.person.side_effect = read
            with self.assertLogs(level="WARNING") as logs, self.assertRaisesRegex(RuntimeError, "strong read"):
                with probe.strong_reads(uuid4(), person):
                    self.assertTrue(recovered.wait(5))
            self.assertNotIn("private", str(logs.output))

        for result in (None, {"person": 1, "version": 6}, {"person": 2, "version": 7}, TimeoutError("private")):
            with self.subTest(result=result):
                check_failure(result)

    def test_an_outage_error_still_reaches_the_recovery_handler(self):
        probe = DataHostProbe.__new__(DataHostProbe)
        probe.app = Mock()
        probe.app.person.side_effect = TimeoutError("private")
        with self.assertLogs(level="WARNING"), self.assertRaisesRegex(RuntimeError, "stop failed"):
            with probe.strong_reads(uuid4(), {"person": 1, "version": 7}):
                raise RuntimeError("stop failed")

    def test_one_snapshot_without_lease_ids_in_the_report(self):
        cluster = ClusterChecks.__new__(ClusterChecks)
        cluster.execute = self.execute
        self.assertEqual(cluster.personhog(), {"ok": 1, "owner": 1})
        self.assertEqual(self.calls, ["assignments", "pods", "routers"])

    def test_inactive_or_unregistered_owner_is_not_healthy(self):
        record = self.records["assignments"]["0"][0]
        for field, value in (("status", "Pending"), ("owner", "unknown"), ("partition", 1)):
            previous = record[field]
            record[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                read_session(self.execute)
            record[field] = previous

    def test_missing_expired_or_incorrect_registrations_fail(self):
        for group, name in (("pods", "personhog-leader-app-1"), ("routers", "router-app-2")):
            registration = self.records[group].pop(name)
            with self.subTest(group=group, kind="missing"), self.assertRaises(ValueError):
                read_session(self.execute)
            self.records[group][name] = (registration[0], 0)
            with self.subTest(group=group, kind="unleased"), self.assertRaises(ValueError):
                read_session(self.execute)
            self.records[group][name] = ({"pod_name": "other", "router_name": "other"}, registration[1])
            with self.subTest(group=group, kind="mismatch"), self.assertRaises(ValueError):
                read_session(self.execute)
            self.records[group][name] = registration
        self.records["pods"]["personhog-leader-app-2"][0]["status"] = "Draining"
        with self.assertRaises(ValueError):
            read_session(self.execute)

    def test_outage_check_uses_a_surviving_member_and_detects_reacquisition(self):
        def compose(*args):
            self.assertEqual(args[:3], ("exec", "-T", "etcd-3"))
            return self.execute("etcd", *args[3:])

        probe = DataHostProbe.__new__(DataHostProbe)
        probe.client = 3
        probe.lab = Mock(compose=compose)
        baseline = probe.personhog()
        name = "router-app-1"
        self.records["routers"][name] = (self.records["routers"][name][0], 204)
        self.assertEqual(probe.personhog(baseline), baseline)
        name = "personhog-leader-app-1"
        self.records["pods"][name] = (self.records["pods"][name][0], 401)
        with self.assertRaisesRegex(RuntimeError, "active leader lease"):
            probe.personhog(baseline)

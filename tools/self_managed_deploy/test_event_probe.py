from threading import Event

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.event_probe import CaptureWindow


class CaptureWindowTest(unittest.TestCase):
    def setUp(self):
        self.pilot = Mock(is_cluster_lab=True)
        self.capture = CaptureWindow(self.pilot, 7, "test-token")

    def test_captures_distinct_batches_before_during_and_after_the_operation(self):
        started, accepted = Event(), Event()
        batches = []

        def send(pilot, token, batch):
            self.assertIs(pilot, self.pilot)
            self.assertEqual(token, "test-token")
            if len(batches) == 1:
                self.assertTrue(started.wait(5))
                accepted.set()
            batches.append(batch)

        def interrupt():
            self.assertEqual(len(batches), 1)
            started.set()
            self.assertTrue(accepted.wait(5))

        with patch("tools.self_managed_deploy.event_probe.capture_batch", side_effect=send):
            self.capture.during(interrupt)
        self.assertEqual([len(batch) for batch in batches], [6, 6, 6])
        expected = {event["uuid"]: event["distinct_id"] for batch in batches for event in batch}
        self.assertEqual(len(expected), 18)
        self.assertEqual(len(set(expected.values())), 18)
        self.assertEqual(self.capture.expected, expected)
        self.assertEqual(self.capture.rejected, 0)

    def test_only_acknowledged_batches_count_toward_standby_coverage(self):
        def request(path, payload, **kwargs):
            results = {item["uuid"]: {"result": "ok"} for item in payload["batch"]}
            if len(self.capture.expected) > 6:
                results[payload["batch"][0]["uuid"]] = {"result": "rejected"}
            response = Mock(headers={"X-Lab-Capture": "capture-standby:3000"})
            response.json.return_value = {"results": results}
            return response

        self.pilot.request.side_effect = request
        self.assertEqual(self.capture.send(), "capture-standby:3000")
        with self.assertRaisesRegex(RuntimeError, "refused"):
            self.capture.send()
        self.assertEqual(self.capture.upstreams, {"capture-standby:3000": 1})

    def test_refused_request_does_not_cancel_recovery_or_pass_the_probe(self):
        completed = Event()

        def operation():
            completed.set()

        with (
            patch("tools.self_managed_deploy.event_probe.capture_batch", side_effect=[None, RuntimeError(), None]),
            self.assertLogs("tools.self_managed_deploy.event_probe", level="WARNING"),
        ):
            self.capture.during(operation)
        self.assertTrue(completed.is_set())
        with self.assertRaisesRegex(RuntimeError, "1 capture requests failed"):
            self.capture.verify(Mock())

    def test_failure_of_the_operation_reaches_the_restore_handler(self):
        with (
            patch("tools.self_managed_deploy.event_probe.capture_batch"),
            self.assertRaisesRegex(ValueError, "stop failed"),
        ):
            self.capture.during(Mock(side_effect=ValueError("stop failed")))

    @patch("tools.self_managed_deploy.event_probe.query_by_id")
    def test_checks_all_three_tables_and_rejects_missing_duplicate_or_wrong_identities(self, query):
        lab = Mock()
        self.assertFalse(self.capture.visible(lab))
        self.capture.expected = {"one": "a", "two": "b"}
        rows = [{"id": "one", "person": "a"}, {"id": "two", "person": "b"}]
        query.return_value = list(reversed(rows))
        self.assertTrue(self.capture.visible(lab))
        self.assertEqual(query.call_count, 3)
        for missing in ([], rows[:1], [*rows, rows[0]], [rows[0], {"id": "two", "person": "c"}]):
            with self.subTest(rows=missing):
                query.side_effect = [rows, rows, missing]
                self.assertFalse(self.capture.visible(lab))
        copies = [dict(row, shard=str(i), replica=f"server-{i}-{j}") for i, row in enumerate(rows) for j in range(3)]
        query.side_effect = [copies] * 3
        self.assertTrue(self.capture.visible(lab, replicas=True))
        query.side_effect = [copies, copies[:-1]]
        self.assertFalse(self.capture.visible(lab, replicas=True))

    def test_rejects_a_project_outside_the_isolated_lab(self):
        with self.assertRaisesRegex(ValueError, "disposable"):
            CaptureWindow(Mock(is_cluster_lab=False), 7, "test-token")

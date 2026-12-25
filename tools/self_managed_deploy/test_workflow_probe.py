import json
from uuid import uuid4

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy.event_probe import event_ready
from tools.self_managed_deploy.workflow_probe import (
    _active,
    _graph,
    _invocation,
    _matcher_passed,
    _metrics_ready,
    check_workflows,
)


class WorkflowProbeTest(unittest.TestCase):
    def test_matcher_must_commit_past_the_test_event_on_its_own_partition(self):
        lab = Mock()
        lab.compose.return_value = json.dumps({"_partition": "3", "_offset": "244"})
        event_id = uuid4()
        for remaining, members, ready in [("244", 2, False), ("-", 2, False), ("245", 1, False), ("245", 2, True)]:
            lab.kafka.return_value = (
                f"GROUP cdp-hogflow-subscription-matcher-consumer\nSTATE Stable\nMEMBERS {members}\nTOTAL-LAG 0\n"
                f"clickhouse_events_json 2 250 215 250 0\nclickhouse_events_json 3 {remaining} 224 245 0\n"
            )
            with self.subTest(remaining=remaining, members=members):
                self.assertEqual(_matcher_passed(lab, 7, event_id), ready)
        self.assertIn("--param_team=7", lab.compose.call_args.args)
        self.assertIn("--param_marker=" + str(event_id), lab.compose.call_args.args)
        self.assertIn("events_json_recent", lab.compose.call_args.args[-1])

    def test_workflow_archive_runs_on_an_interrupted_probe(self):
        pilot = Mock()
        flow = str(uuid4())
        pilot.request.return_value.json.side_effect = [{"id": flow, "status": "active"}, {"status": "archived"}]
        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            with _active(pilot, 7, _graph("probe", schedule=True)):
                raise RuntimeError("interrupted")
        pilot.request.assert_called_with(f"/api/projects/7/hog_flows/{flow}/", {"status": "archived"}, method="PATCH")

    def test_event_branch_cannot_pass_with_duplicate_or_changed_rows(self):
        lab = Mock()
        event = {"event": "joined", "distinct_id": "a", "region": "pilot"}
        marker = uuid4()
        lab.compose.return_value = json.dumps(event)
        self.assertTrue(event_ready(lab, 7, marker, ("joined", "a")))
        for rows in ([event, event], [{**event, "distinct_id": "b"}], [{**event, "region": "other"}]):
            lab.compose.return_value = "\n".join(map(json.dumps, rows))
            with self.assertRaisesRegex(RuntimeError, "duplicated"):
                event_ready(lab, 7, marker, ("joined", "a"))

    def test_metrics_require_each_expected_step_exactly_once(self):
        lab = Mock()
        path = f"/api/projects/7/hog_flows/{uuid4()}"

        def metric(node, kind="succeeded", total="1"):
            return json.dumps({"instance_id": node, "metric_name": kind, "total": total})

        base = [metric("", "triggered"), metric(""), metric("exit_node")]
        lab.compose.return_value = "\n".join(base)
        self.assertTrue(_metrics_ready(lab, 7, path, schedule=True))
        self.assertFalse(_metrics_ready(lab, 7, path, schedule=False))
        lab.compose.return_value = "\n".join([*base, metric("wait_node")])
        self.assertTrue(_metrics_ready(lab, 7, path, schedule=False))
        for bad in (metric("timeout"), metric("wait_node", total="2"), metric("wait_node", "failed")):
            lab.compose.return_value = "\n".join([*base, bad])
            with self.subTest(extra=bad), self.assertRaisesRegex(RuntimeError, "unexpected"):
                _metrics_ready(lab, 7, path, schedule=False)

    def test_invocation_results_reject_retries_and_duplicates(self):
        pilot = Mock()
        success = {"status": "succeeded", "attempts": 0, "is_retry": False}
        for rows in (
            [success, success],
            [{**success, "is_retry": True}],
            [{**success, "attempts": 1}],
            [{**success, "status": "failed"}],
        ):
            pilot.request.return_value.json.return_value = rows
            with self.subTest(rows=rows), self.assertRaises(RuntimeError):
                _invocation(pilot, "/flow")

    def test_interrupted_event_wait_also_releases_the_schedule(self):
        pilot = Mock()
        flow = str(uuid4())
        pilot.request.return_value.json.side_effect = [
            {"id": flow, "status": "active"},
            {"id": str(uuid4())},
            {"status": "archived"},
        ]
        with (
            patch("tools.self_managed_deploy.workflow_probe._event_wait", side_effect=RuntimeError("interrupted")),
            self.assertRaisesRegex(RuntimeError, "interrupted"),
        ):
            check_workflows(pilot, Mock(), 7, "example")
        pilot.request.assert_called_with(f"/api/projects/7/hog_flows/{flow}/", {"status": "archived"}, method="PATCH")

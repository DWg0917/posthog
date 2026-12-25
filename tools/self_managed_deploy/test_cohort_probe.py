import json
from datetime import UTC, datetime
from uuid import uuid4

import unittest
from unittest.mock import Mock, call, patch

from tools.self_managed_deploy.cohort_probe import (
    _check_flag,
    _during_outage,
    _event,
    _same_person,
    _stored,
    _wait_ready,
    check_realtime_cohorts,
    checkpoint_reader,
)
from tools.self_managed_deploy.event_probe import capture_batch


class CohortProbeTest(unittest.TestCase):
    def test_rejects_an_address_outside_a_cluster_lab_before_capture(self):
        pilot = Mock(is_cluster_lab=False)
        with self.assertRaisesRegex(ValueError, "disposable"):
            check_realtime_cohorts(pilot, Mock(), 12, "fake-token")
        pilot.request.assert_not_called()

    def test_serving_checks_the_project_and_environment_before_creating_events(self):
        pilot = Mock(is_cluster_lab=True)
        for config in (
            {},
            {"access": "off", "max_cohorts": None},
            {"access": "serving", "max_cohorts": 10},
            {"access": "serving"},
        ):
            pilot.request.reset_mock()
            pilot.request.return_value.json.side_effect = [
                {"realtime_cohorts": {"access": "serving", "max_cohorts": None}},
                {"realtime_cohorts": config},
            ]
            with self.subTest(config=config), self.assertRaisesRegex(RuntimeError, "environments"):
                check_realtime_cohorts(pilot, Mock(), 7, "fake-token")
            self.assertEqual(pilot.request.call_args_list, [call("/api/projects/7/"), call("/api/environments/7/")])

    def test_interrupted_failover_restarts_the_owner_and_leaves_the_other_host_running(self):
        compose = Mock()
        healthy = {"State": "running", "Health": "healthy"}
        with (
            patch("tools.self_managed_deploy.cohort_probe._current_owner", return_value=2),
            patch(
                "tools.self_managed_deploy.cohort_probe._state",
                side_effect=[healthy, healthy, {"State": "exited", "ExitCode": 137}, healthy],
            ),
            patch("tools.self_managed_deploy.cohort_probe._metric", side_effect=[121, 182]),
            self.assertRaisesRegex(RuntimeError, "capture failed"),
        ):
            _during_outage(Mock(), Mock(), 7, compose, Mock(side_effect=RuntimeError("capture failed")))
        self.assertEqual(
            compose.call_args_list,
            [
                call("stop", "--timeout", "0", "second-cohort-stream-processor", timeout=40),
                call("start", "second-cohort-stream-processor", timeout=110),
            ],
        )

    def test_data_outage_observes_the_same_checkpoint_writer_through_a_surviving_node(self):
        lab, compose = Mock(), Mock()
        self.assertIsNone(checkpoint_reader(lab, 2, {"web"}, compose))
        with (
            patch("tools.self_managed_deploy.cohort_probe._current_owner", side_effect=[None, 2, 2, 2, 1]) as lookup,
            patch("tools.self_managed_deploy.cohort_probe._metric", side_effect=[121, 182]) as metric,
        ):
            with self.assertRaisesRegex(RuntimeError, "no active lease"):
                checkpoint_reader(lab, 2, {"cohort-stream-processor"}, compose)
            read = checkpoint_reader(lab, 2, {"cohort-stream-processor"}, compose)
            assert read is not None
            self.assertEqual((read(), read()), (121, 182))
            with self.assertRaisesRegex(RuntimeError, "lease changed"):
                read()
            self.assertEqual(lookup.call_args_list, [call(lab, 2)] * 5)
            self.assertEqual(
                metric.call_args_list,
                [call(compose, "second-cohort-stream-processor", "checkpoint_last_upload_timestamp_seconds")] * 2,
            )

    def test_a_lease_change_before_the_outage_prevents_the_stop(self):
        compose = Mock()
        with (
            patch("tools.self_managed_deploy.cohort_probe._current_owner", side_effect=[1, 2]),
            patch(
                "tools.self_managed_deploy.cohort_probe._state", return_value={"State": "running", "Health": "healthy"}
            ),
            patch("tools.self_managed_deploy.cohort_probe._metric", side_effect=[121, 182]),
            self.assertRaisesRegex(RuntimeError, "ownership changed"),
        ):
            _during_outage(Mock(), Mock(), 7, compose, Mock())
        compose.assert_not_called()

    def test_requires_each_event_to_be_accepted(self):
        pilot = Mock()
        pilot.request.return_value.json.return_value = {"results": {"a": {"result": "ok"}, "b": {"result": "rejected"}}}
        with self.assertRaisesRegex(RuntimeError, "refused"):
            capture_batch(pilot, "fake-token", [{"uuid": "a"}, {"uuid": "b"}])

    def test_waits_for_the_same_person_and_property_before_creating_the_cohort(self):
        lab = Mock()
        person_id = str(uuid4())
        sample = _event("probe", "profile-only", datetime.now(UTC), action=False)
        row = json.dumps(
            {
                "event": "probe-control",
                "distinct_id": "profile-only",
                "person_id": person_id,
                "region": "pilot",
                "historical": 1,
            }
        )
        lab.compose.side_effect = ["", row, "", row, '{"value":"probe-control"}', row, '{"value":"probe"}']
        for expected in (False, False, False, True):
            self.assertEqual(_stored(lab, 7, sample), expected)
        self.assertIn("--param_marker=" + person_id, lab.compose.call_args.args)
        self.assertIn("--param_team=7", lab.compose.call_args.args)
        lab.compose.side_effect = [row.replace("pilot", "other")]
        with self.assertRaisesRegex(RuntimeError, "Unexpected historical"):
            _stored(lab, 7, sample)

    @patch("tools.self_managed_deploy.cohort_probe.time.sleep")
    def test_a_task_in_progress_is_not_an_evaluable_cohort(self, sleep):
        pilot = Mock()
        pilot.request.return_value.json.side_effect = [
            {"id": 23, "name": "probe", "realtime_enabled": True, "realtime": {"state": state}}
            for state in ("building", "rebuilding", "ready", "needs_attention")
        ]
        _wait_ready(pilot, "/detail/", "probe")
        self.assertEqual(sleep.call_count, 2)
        with self.assertRaisesRegex(RuntimeError, "needs_attention"):
            _wait_ready(pilot, "/detail/", "probe")

    def test_missing_flag_is_not_a_negative_and_every_identity_must_match(self):
        pilot = Mock()

        def check(_message, predicate):
            self.assertFalse(predicate())
            self.assertTrue(predicate())

        pilot.request.return_value.json.side_effect = [
            {"flags": {}},
            {"flags": {"probe": {"enabled": False}}},
            {"result": True},
        ]
        with patch("tools.self_managed_deploy.cohort_probe.wait_for", side_effect=check):
            with self.assertRaisesRegex(RuntimeError, "different results"):
                _check_flag(pilot, "fake-token", "probe", "/flags/1/", {"control": False})

    def test_merge_requires_both_identifiers_to_resolve_to_the_same_unique_person(self):
        pilot = Mock()
        aliases = ("anonymous", "signed-in")
        person = {"uuid": str(uuid4()), "distinct_ids": list(reversed(aliases))}
        page = {"results": [person], "next": None}
        for other, matches in (
            ({"results": []}, False),
            ({"results": [{**person, "distinct_ids": ["signed-in"]}]}, False),
            ({"results": [{**person, "uuid": str(uuid4())}]}, False),
            (page, True),
        ):
            with self.subTest(other=other):
                pilot.request.reset_mock()
                pilot.request.return_value.json.side_effect = [page, other]
                self.assertEqual(_same_person(pilot, 7, aliases), matches)
                self.assertEqual(
                    pilot.request.call_args_list,
                    [call("/api/projects/7/persons/", params={"distinct_id": identity}) for identity in aliases],
                )
        pilot.request.return_value.json.side_effect = [{"results": [person, person]}]
        with self.assertRaisesRegex(RuntimeError, "more than one person"):
            _same_person(pilot, 7, aliases)

    def test_failover_checks_both_aliases_enter_and_exit_together_with_an_independent_control(self):
        pilot = Mock(is_cluster_lab=True)
        pilot.request.return_value.json.side_effect = [{"id": 31, "realtime_enabled": True}, {"id": 42}]
        with (
            patch("tools.self_managed_deploy.cohort_probe.capture_batch") as capture,
            patch("tools.self_managed_deploy.cohort_probe._stored", return_value=True),
            patch("tools.self_managed_deploy.cohort_probe._wait_ready"),
            patch("tools.self_managed_deploy.cohort_probe._check_serving"),
            patch("tools.self_managed_deploy.cohort_probe._during_outage", side_effect=lambda *args: args[-1]()),
            patch("tools.self_managed_deploy.cohort_probe._same_person", return_value=True) as person,
            patch("tools.self_managed_deploy.cohort_probe._check_flag") as evaluate,
        ):
            check_realtime_cohorts(pilot, Mock(), 7, "fake-token", failover_compose=Mock())
        samples, [live], [merge], [leave] = [c.args[-1] for c in capture.call_args_list]
        source, other, target = [e["distinct_id"] for e in samples]
        self.assertEqual(merge["event"], "$identify")
        self.assertEqual(merge["properties"]["$anon_distinct_id"], source)
        self.assertEqual(merge["distinct_id"], target)
        self.assertEqual(leave["distinct_id"], target)
        self.assertNotEqual(leave["properties"]["$set"], samples[0]["properties"]["$set"])
        person.assert_called_once_with(pilot, 7, (source, target))
        self.assertEqual(
            [c.args[-1] for c in evaluate.call_args_list],
            [
                {source: True, other: False, target: False},
                {source: True, other: False, target: False, live["distinct_id"]: True},
                {source: True, other: False, target: True, live["distinct_id"]: True},
                {source: False, other: False, target: False, live["distinct_id"]: True},
            ],
        )

    def test_evaluation_failure_archives_the_flag_before_the_cohort(self):
        pilot = Mock(is_cluster_lab=True)
        pilot.request.return_value.json.side_effect = [{"id": 31, "realtime_enabled": True}, {"id": 42}]
        with (
            patch("tools.self_managed_deploy.cohort_probe.capture_batch") as capture,
            patch("tools.self_managed_deploy.cohort_probe._stored", return_value=True),
            patch("tools.self_managed_deploy.cohort_probe._wait_ready"),
            patch("tools.self_managed_deploy.cohort_probe._check_serving"),
            patch("tools.self_managed_deploy.cohort_probe._check_flag", side_effect=[None, TimeoutError()]) as evaluate,
            self.assertRaises(TimeoutError),
        ):
            check_realtime_cohorts(pilot, Mock(), 7, "fake-token")
        samples = capture.call_args_list[0].args[-1]
        marker = samples[0]["event"]
        self.assertEqual(
            [(row["event"] == marker, row["properties"]["$set"]["cohort_pilot"] == marker) for row in samples],
            [(True, True), (True, False), (False, True)],
        )
        self.assertEqual(list(evaluate.call_args_list[-1].args[-1].values()), [True, False, False, True])
        self.assertEqual(
            pilot.request.call_args_list[-3:],
            [
                call("/api/projects/7/feature_flags/42/", {"deleted": True}, method="PATCH"),
                call("/api/projects/7/cohorts/31/realtime/", {"enabled": False}),
                call("/api/projects/7/cohorts/31/", {"deleted": True}, method="PATCH"),
            ],
        )

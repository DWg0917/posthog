import io
from contextlib import redirect_stderr

import unittest
from unittest.mock import Mock, patch

from tools.self_managed_deploy import load_probe


class LoadProbeTest(unittest.TestCase):
    def test_forced_exit_under_load_always_restores_the_selected_primary(self):
        app = Mock(spec=load_probe.CompactProbe)
        trace = (
            ["capture:3000", "second-capture:3000"] * 20 + ["capture-standby:3000"] * 20 + ["second-capture:3000"] * 340
        )
        with (
            patch.object(load_probe, "ThreadPoolExecutor") as executor,
            patch.object(load_probe, "Event") as event,
            patch.object(load_probe, "wait_for"),
            patch.object(load_probe, "record") as record,
        ):
            future = executor.return_value.__enter__.return_value.submit.return_value
            event.return_value.wait.return_value = True
            future.done.return_value = False
            future.result.return_value = trace
            app.compose.return_value = "137"
            load_probe.capture_under_load(app, "test", "app-1")
            self.assertEqual(app.compose.call_args_list[0].args, ("stop", "-t", "0", "capture"))
            self.assertEqual(record.call_args.kwargs["standby_batches"], 20)
            for routes in (trace[:-1], [*trace[:-1], "capture-standby:3000"], ["capture:3000"] * 400):
                future.result.return_value = routes
                with self.assertRaisesRegex(RuntimeError, "survivor routing"):
                    load_probe.capture_under_load(app, "test", "app-1")
                self.assertEqual(app.compose.call_args.args[0], "up")
                self.assertEqual(app.compose.call_args.args[-1], "capture")
                self.assertIn("--no-recreate", app.compose.call_args.args)

    def test_reserves(self):
        load_probe.guard({"disk_gib": 35, "memory_gib": 6})
        for disk, memory in ((34.99, 7), (50, 5.99)):
            with self.subTest(disk=disk, memory=memory), self.assertRaisesRegex(RuntimeError, "reserve"):
                load_probe.guard({"disk_gib": disk, "memory_gib": memory})

    def sample(
        self,
        baseline=None,
        *,
        app="id1 /app running 1 false healthy",
        lag=0,
        state="Stable",
        data="id2 /db running 0 false none",
    ):
        probe = Mock(project="app", docker=["docker"])
        probe.lab.docker = ["docker", "compose", "-p", "data"]
        groups = dict.fromkeys((*load_probe.GROUPS, *load_probe.CLICKHOUSE_GROUPS), (state, 3, lag))
        with (
            patch.object(load_probe, "resources", return_value={"disk_gib": 80, "memory_gib": 25}),
            patch.object(load_probe, "record"),
            patch.object(load_probe, "group_summary", return_value=groups),
            patch.object(load_probe.subprocess, "check_output", side_effect=["id1", app, "id2", data]),
        ):
            return load_probe.sample(probe, baseline)

    def test_rejects_restarts_replacements_and_incomplete_samples(self):
        baseline = self.sample()
        self.assertEqual(baseline, self.sample(baseline))
        for change in (
            "id1 /app running 2 false healthy",
            "id3 /app running 1 false healthy",
            "id1 /other running 1 false healthy",
            "",
        ):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.sample(baseline, app=change)
        with self.assertRaises(RuntimeError):
            self.sample({**baseline, "/lost": ("id4", 0)})

    def test_consumer_and_container_failures(self):
        for options in [
            {"lag": 50001},
            {"state": "Empty"},
            {"data": "id2 /db running 0 true none"},
            {"data": "id2 /db running 0 false unhealthy"},
        ]:
            with self.subTest(options=options), self.assertRaisesRegex(RuntimeError, "consumer or container health"):
                self.sample(**options)

    def run_probe(self, *args):
        argv = ["load_probe", "--directory", ".", "--project", "lab", "--lab-address", "10.0.0.7", *args]
        with patch.object(load_probe.sys, "argv", argv):
            load_probe.main()

    def test_ambiguous_or_unbounded_duration_rejected_before_connecting(self):
        for args in [("--minutes", "0"), ("--minutes", "60"), ("--hours", "1", "--minutes", "1")]:
            with self.subTest(args=args), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                self.run_probe(*args)

    def test_short_run_checks_last_idle_period_and_both_origins(self):
        clock = 0.0

        def wait(seconds):
            nonlocal clock
            clock += seconds

        with (
            patch.object(load_probe, "AppProbe") as app,
            patch.object(load_probe, "record") as record,
            patch.object(load_probe, "sample") as sample,
            patch.object(load_probe, "exercise") as exercise,
            patch.object(load_probe.time, "monotonic", side_effect=lambda: clock),
            patch.object(load_probe.time, "sleep", side_effect=wait),
        ):
            app.return_value.pilot.login.return_value = (1, "example")
            self.run_probe("--minutes", "2")
            self.assertEqual(exercise.call_count, 2)
            self.assertEqual(sample.call_count, 4)
            sample.assert_called_with(app.return_value, sample.return_value)
            self.assertEqual(app.return_value.session.call_count, 2)
            record.assert_called_once_with("complete", elapsed_s=120)

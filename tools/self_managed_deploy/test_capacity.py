import unittest

from tools.self_managed_deploy.renderer import capacity_environment, render_multihost_compose
from tools.self_managed_deploy.test_renderer import ENDPOINTS, compose_config


class LocalCapacityTest(unittest.TestCase):
    def test_both_application_hosts_share_settings_without_changing_other_containers(self):
        capacity = {
            "log_query_max_bytes": 16_000_000_000,
            "replay_requests_per_minute": 30,
            "replay_requests_per_hour": 120,
        }
        env = {
            "SELF_MANAGED_LOG_QUERY_MAX_BYTES": "16000000000",
            "SELF_MANAGED_REPLAY_REQUESTS_PER_MINUTE": "30",
            "SELF_MANAGED_REPLAY_REQUESTS_PER_HOUR": "120",
        }
        for host in ("app-1", "app-2"):
            services = render_multihost_compose(
                compose_config(), {**ENDPOINTS, "resource_limits": capacity}, "lb", host
            )["services"]
            for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
                with self.subTest(host=host, service=name):
                    self.assertLessEqual(env.items(), services[name]["environment"].items())
            for name in ("proxy", "feature-flags"):
                self.assertFalse(set(env).intersection(services[name]["environment"]))

    def test_defaults_come_from_django_and_partial_settings_preserve_the_other_defaults(self):
        self.assertEqual(capacity_environment({}), {})
        self.assertEqual(
            capacity_environment({"resource_limits": {"replay_requests_per_minute": 75}}),
            {"SELF_MANAGED_REPLAY_REQUESTS_PER_MINUTE": "75"},
        )

    def test_fails_closed_on_unknown_keys_or_values_that_could_turn_off_protection(self):
        for limits in [
            None,
            [],
            5,
            {"max_queries": 100},
            *[{"log_query_max_bytes": value} for value in (0, -3, False, True, "10", 1.8, 2**63)],
        ]:
            with self.subTest(limits=limits), self.assertRaisesRegex(ValueError, "resource_limits"):
                render_multihost_compose(compose_config(), {**ENDPOINTS, "resource_limits": limits}, "lb")
        with self.assertRaisesRegex(ValueError, "resource_limits"):
            render_multihost_compose(
                compose_config(),
                {**ENDPOINTS, "service_environment_overrides": {"web": {"SELF_MANAGED_REPLAY_REQUESTS_PER_HOUR": "0"}}},
                "lb",
            )

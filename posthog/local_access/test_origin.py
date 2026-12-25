import json

from unittest.mock import patch

from django.test import RequestFactory, SimpleTestCase, override_settings

import requests

from posthog.health import readyz


@override_settings(
    SELF_MANAGED_LOCAL_FEATURES=True,
    EE_AVAILABLE=False,
    CLOUD_DEPLOYMENT=None,
    PRESTOP_MARKER_FILE="",
    CAPTURE_INTERNAL_URL="http://capture:3000",
)
class LocalOriginTest(SimpleTestCase):
    def setUp(self):
        super().setUp()
        self.factory = RequestFactory()
        self.postgres = self.enterContext(patch("posthog.health.is_postgres_connected", return_value=True))
        self.cache = self.enterContext(patch("posthog.health.is_cache_backend_connected", return_value=True))
        self.frontend = self.enterContext(patch("posthog.health._can_serve_frontend", return_value=True))
        self.probe = self.enterContext(patch("posthog.health.internal_requests.get"))
        self.probe.return_value.status_code = 200

    def test_only_the_origin_check_contacts_capture_on_its_own_host(self):
        self.assertEqual(readyz(self.factory.get("/_readyz?role=web")).status_code, 200)
        self.probe.assert_not_called()

        for host in ("capture", "second-capture"):
            with self.subTest(host=host), override_settings(CAPTURE_INTERNAL_URL=f"http://{host}:3000"):
                self.probe.reset_mock()
                response = readyz(self.factory.get("/_readyz?role=origin"))
                self.assertEqual(response.status_code, 200)
                self.assertEqual(
                    json.loads(response.content), {"postgres": True, "cache": True, "frontend": True, "capture": True}
                )
                self.probe.assert_called_once_with(
                    f"http://{host}:3000/_readiness", timeout=(0.35, 0.6), allow_redirects=False
                )

    def test_down_or_draining_capture_keeps_web_alive_but_fails_the_origin(self):
        for result in (302, 503, requests.Timeout(), requests.ConnectionError()):
            with self.subTest(result=result):
                if isinstance(result, Exception):
                    self.probe.side_effect = result
                else:
                    self.probe.return_value.status_code = result
                response = readyz(self.factory.get("/_readyz?role=origin&exclude=capture"))
                self.assertEqual(response.status_code, 503)
                self.assertFalse(json.loads(response.content)["capture"])
                self.assertEqual(readyz(self.factory.get("/_readyz?role=web")).status_code, 200)

    def test_origin_always_checks_the_web_dependencies(self):
        for name in ("postgres", "cache", "frontend"):
            with self.subTest(name=name):
                check = getattr(self, name)
                check.return_value = False
                response = readyz(self.factory.get(f"/_readyz?role=origin&exclude={name}"))
                self.assertEqual(response.status_code, 503)
                self.assertFalse(json.loads(response.content)[name])
                check.return_value = True

    def test_unrecognized_destinations_are_never_contacted(self):
        for url in ("", "http://capture:3000@example.com", "http://other.example.com:3000"):
            with self.subTest(url=url), override_settings(CAPTURE_INTERNAL_URL=url):
                self.assertEqual(readyz(self.factory.get("/_readyz?role=origin")).status_code, 503)
        self.probe.assert_not_called()

    def test_other_deployments_keep_the_existing_roles(self):
        for options in ({"SELF_MANAGED_LOCAL_FEATURES": False}, {"EE_AVAILABLE": True}, {"CLOUD_DEPLOYMENT": "US"}):
            with self.subTest(options=options), override_settings(**options):
                self.assertEqual(readyz(self.factory.get("/_readyz?role=origin")).status_code, 400)
        self.probe.assert_not_called()
        self.postgres.assert_not_called()

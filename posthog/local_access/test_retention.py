from datetime import timedelta
from urllib.parse import urlsplit
from uuid import uuid4

from unittest import skipUnless
from unittest.mock import AsyncMock, patch

from django.apps import apps
from django.conf import settings
from django.test import TestCase

from rest_framework.test import APIClient

from posthog.api.local_billing import feature_product
from posthog.constants import AvailableFeature
from posthog.models import Organization, OrganizationMembership, Team, User

from products.exports.backend.facade.exporters import AssetRenderer
from products.session_replay.backend.facade.api import parse_feature_to_entitlement
from products.session_replay.backend.facade.contracts import VALID_RETENTION_PERIODS


@skipUnless(apps.is_installed("posthog.local_access"), "Requires the self-managed access application")
class LocalRetentionTest(TestCase):
    def setUp(self):
        super().setUp()
        self.org = Organization.objects.create(name="Replay lab")
        self.team = Team.objects.create(organization=self.org, name="Replay test")
        self.user = User.objects.create_user(
            email=f"admin-{uuid4().hex}@example.com",
            password=None,
            first_name="Example",
            current_organization=self.org,
            current_team=self.team,
            is_email_verified=True,
        )
        OrganizationMembership.objects.create(
            organization=self.org, user=self.user, level=OrganizationMembership.Level.OWNER
        )
        self.api = APIClient(HTTP_HOST=urlsplit(settings.SITE_URL).netloc)
        self.api.force_authenticate(self.user)

    def test_replay_exports_require_a_renderer_without_applying_a_monthly_quota(self):
        path = f"/api/projects/{self.team.pk}/exports"
        self.assertFalse(self.user.is_staff)
        client = APIClient(HTTP_HOST=urlsplit(settings.SITE_URL).netloc)
        client.force_login(self.user)
        start = AsyncMock()
        renderer = AssetRenderer(start=start, timeout=timedelta(minutes=5))
        target = "products.exports.backend.api.exports"
        payload = {"export_format": "video/mp4", "export_context": {"session_recording_id": str(uuid4())}}
        with patch(f"{target}.get_asset_renderer", return_value=None):
            self.assertEqual(client.post(path, payload, format="json", secure=True).status_code, 400)
        with (
            patch(f"{target}.get_asset_renderer", return_value=renderer),
            patch(f"{target}.get_full_video_exports_limit_for_organization", return_value=0) as plan_limit,
        ):
            result = client.post(path, payload, format="json", secure=True)
            plan_limit.assert_not_called()
            with patch(f"{target}.uses_local_access", return_value=False):
                limited = client.post(path, payload, format="json", secure=True)
        self.assertEqual(result.status_code, 201)
        self.assertEqual(limited.status_code, 400)
        self.assertEqual(limited.json()["attr"], "export_limit_exceeded")
        start.assert_awaited_once()
        assert start.await_args is not None
        self.assertEqual(start.await_args.args[0].team_id, self.team.pk)

    def test_advertised_duration_covers_all_supported_periods(self):
        feature = self.org.get_available_feature(AvailableFeature.SESSION_REPLAY_DATA_RETENTION)
        assert feature is not None
        self.assertEqual(feature_product(feature["key"]), "session_replay")
        self.assertEqual(parse_feature_to_entitlement(feature), VALID_RETENTION_PERIODS[-1])

    def test_replay_capture_controls_are_included_without_a_subscription(self):
        base = f"/api/organizations/{self.org.id}/"
        overview = self.api.get(base + "billing/", secure=True)
        self.assertEqual(overview.status_code, 200)
        self.assertFalse(overview.json()["has_active_subscription"])
        replay = next(product for product in overview.json()["products"] if product["type"] == "session_replay")
        features = {feature["key"]: feature["limit"] for feature in replay["features"]}
        for key in (
            "session_replay_sampling",
            "replay_recording_duration_minimum",
            "replay_feature_flag_based_recording",
        ):
            with self.subTest(key=key):
                self.assertTrue(self.org.is_feature_available(key))
                self.assertIsNone(features[key])

    def test_project_and_environment_accept_supported_durations_and_reject_unknown_ones(self):
        for resource in ("projects", "environments"):
            url = f"/api/{resource}/{self.team.pk}/"
            for period in VALID_RETENTION_PERIODS:
                with self.subTest(resource=resource, period=period):
                    response = self.api.patch(
                        url, {"session_recording_retention_period": period}, format="json", secure=True
                    )
                    self.assertEqual(response.status_code, 200)
                    self.team.refresh_from_db()
                    self.assertEqual(self.team.session_recording_retention_period, period)
            response = self.api.patch(url, {"session_recording_retention_period": "9h"}, format="json", secure=True)
            self.assertEqual(response.status_code, 400)
            self.team.refresh_from_db()
            self.assertEqual(self.team.session_recording_retention_period, VALID_RETENTION_PERIODS[-1])

    @patch(
        "posthog.permissions._FORCE_ENABLED_FLAGS",
        frozenset({"logs-settings-custom-retention", "tracing-settings-retention"}),
    )
    def test_logs_and_traces_allow_independent_retention_and_reject_unsupported_values(self):
        self.assertEqual(feature_product("logs_retention_30d"), "logs")
        root = f"/api/projects/{self.team.pk}/"
        for days in (True, 31, 2610):
            with self.subTest(days=days):
                response = self.api.patch(root, {"logs_settings": {"retention_days": days}}, format="json", secure=True)
                self.assertEqual(response.status_code, 400)
        logs = self.api.patch(root, {"logs_settings": {"retention_days": 30}}, format="json", secure=True)
        self.assertEqual(logs.status_code, 200)
        traces = self.api.patch(root + "tracing_config/", {"retention_days": 60}, format="json", secure=True)
        self.assertEqual(traces.status_code, 200)
        self.team.refresh_from_db()
        assert self.team.logs_settings is not None
        self.assertEqual(self.team.logs_settings["retention_days"], 30)
        alias = f"/api/environments/{self.team.pk}/tracing_config/"
        self.assertEqual(self.api.get(alias, secure=True).json()["retention_days"], 60)
        self.assertEqual(self.api.patch(alias, {"retention_days": 90}, format="json", secure=True).status_code, 400)

    @patch(
        "posthog.permissions._FORCE_ENABLED_FLAGS",
        frozenset(
            {"logs-settings-custom-retention", "logs-settings-retention-rules", "tracing-settings-retention-rules"}
        ),
    )
    def test_retention_rules_are_scoped_to_the_product_and_project(self):
        root = f"/api/projects/{self.team.pk}/"
        other = Team.objects.create(organization=self.org, name="Other project")
        for product, days in (("logs", 60), ("tracing", 90)):
            with self.subTest(product=product):
                path = f"{product}/retention_rules/"
                rule = {
                    "name": "Keep service records",
                    "enabled": True,
                    "config": {
                        "retention_days": days,
                        "filter_group": {"type": "AND", "values": [{"type": "AND", "values": []}]},
                    },
                }
                created = self.api.post(root + path, rule, format="json", secure=True)
                self.assertEqual(created.status_code, 201)
                self.assertEqual(created.json()["config"]["retention_days"], days)
                detail = path + created.json()["id"] + "/"
                self.assertEqual(self.api.get(root + detail, secure=True).status_code, 200)
                self.assertEqual(self.api.get(f"/api/projects/{other.pk}/" + detail, secure=True).status_code, 404)
                other_product = "tracing" if product == "logs" else "logs"
                self.assertEqual(
                    self.api.get(root + detail.replace(product, other_product, 1), secure=True).status_code, 404
                )

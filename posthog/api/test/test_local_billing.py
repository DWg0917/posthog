from datetime import UTC, datetime
from urllib.parse import urlsplit
from uuid import uuid4

from unittest.mock import patch

from django.conf import settings
from django.test import TestCase, override_settings
from django.urls import include, path

from rest_framework.test import APIClient

from posthog.api.local_billing import LocalBillingViewSet
from posthog.api.organization import OrganizationViewSet
from posthog.api.routing import DefaultRouterPlusPlus
from posthog.models import Organization, OrganizationMembership, Team, User

router = DefaultRouterPlusPlus()
organizations = router.register("organizations", OrganizationViewSet, "organizations")
organizations.register("billing", LocalBillingViewSet, "local_billing", ["organization_id"])
urlpatterns = [path("api/", include(router.urls))]


@override_settings(
    ROOT_URLCONF=__name__,
    SELF_MANAGED_LOCAL_FEATURES=True,
    SELF_MANAGED_EVENT_PRICE_FEN_PER_MILLION=101,
    EE_AVAILABLE=False,
    CLOUD_DEPLOYMENT=None,
    DEBUG=False,
)
class LocalBillingTest(TestCase):
    def setUp(self):
        super().setUp()
        self.org = Organization.objects.create(name="Example")
        self.team = Team.objects.create(organization=self.org, name="Analytics")
        self.other_org = Organization.objects.create(name="Other")
        Team.objects.create(organization=self.other_org, name="Private")
        self.client = APIClient(HTTP_HOST=urlsplit(settings.SITE_URL).netloc)
        self.path = f"/api/organizations/{self.org.id}/billing/"

    def sign_in(self, level: OrganizationMembership.Level) -> None:
        user = User.objects.create_user(
            email=f"example-{uuid4().hex}@example.com",
            password=None,
            first_name="Example",
            current_organization=self.org,
            current_team=self.team,
            is_email_verified=True,
        )
        OrganizationMembership.objects.create(organization=self.org, user=user, level=level)
        self.client.force_authenticate(user)

    def test_members_can_see_the_catalog_and_their_projects_but_no_statement(self):
        self.sign_in(OrganizationMembership.Level.MEMBER)
        response = self.client.get(self.path, secure=True)
        self.assertEqual(response.status_code, 200)
        catalog = response.json()
        self.assertFalse(catalog["has_active_subscription"])
        self.assertTrue(catalog["products"])
        self.assertTrue(all(product["no_billing_limit"] for product in catalog["products"]))
        keys = [feature["key"] for product in catalog["products"] for feature in product["features"]]
        self.assertCountEqual(keys, [feature["key"] for feature in self.org.local_features() or []])
        projects = self.client.get(self.path + "projects/", secure=True)
        self.assertEqual(projects.status_code, 200)
        self.assertEqual(
            projects.json()["results"], [{"id": self.team.project_id, "name": self.team.project.name, "deleted": False}]
        )
        with patch("posthog.entitlements.local_event_counts.count_events") as count:
            response = self.client.get(self.path + "statement/", {"month": "2024-02"}, secure=True)
        self.assertEqual(response.status_code, 403)
        count.assert_not_called()

    def test_admin_estimate_is_organization_scoped_and_includes_idle_environments(self):
        self.sign_in(OrganizationMembership.Level.ADMIN)
        idle = Team.objects.create(organization=self.org, name="Idle")
        with patch(
            "posthog.entitlements.local_event_counts.count_events", return_value=[(self.team.id, 500_000)]
        ) as count:
            response = self.client.get(self.path + "statement/", {"month": "2024-02"}, secure=True)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(count.call_count, 29)
        self.assertTrue(all(call.args[0] == tuple(sorted([self.team.id, idle.id])) for call in count.call_args_list))
        self.assertEqual(
            response.json(),
            {
                "organization_id": str(self.org.id),
                "start": datetime(2024, 2, 1, tzinfo=UTC).isoformat(),
                "end_exclusive": datetime(2024, 3, 1, tzinfo=UTC).isoformat(),
                "events_by_team": {str(self.team.id): 14_500_000, str(idle.id): 0},
                "events": 14_500_000,
                "price_fen_per_million": 101,
                "amount_fen": 1465,
                "currency": "CNY",
            },
        )

    def test_an_owner_cannot_read_another_organization(self):
        self.sign_in(OrganizationMembership.Level.OWNER)
        with patch("posthog.entitlements.local_event_counts.count_events") as count:
            for suffix in ("", "projects/", "statement/?month=2024-02"):
                with self.subTest(suffix=suffix):
                    response = self.client.get(f"/api/organizations/{self.other_org.id}/billing/{suffix}", secure=True)
                    self.assertIn(response.status_code, [403, 404])
            count.assert_not_called()

    def test_invalid_and_future_months_do_not_query_clickhouse(self):
        self.sign_in(OrganizationMembership.Level.OWNER)
        with patch("posthog.entitlements.local_event_counts.count_events") as count:
            for month in ("2024-13", "2024-3", "9999-12", ""):
                with self.subTest(month=month):
                    response = self.client.get(self.path + "statement/", {"month": month}, secure=True)
                    self.assertEqual(response.status_code, 400)
            count.assert_not_called()

    @override_settings(SELF_MANAGED_LOCAL_FEATURES=False)
    def test_no_local_data_outside_a_self_managed_installation(self):
        self.sign_in(OrganizationMembership.Level.OWNER)
        with patch("posthog.entitlements.local_event_counts.count_events") as count:
            for suffix in ("", "projects/", "statement/?month=2024-02"):
                with self.subTest(suffix=suffix):
                    self.assertEqual(self.client.get(self.path + suffix, secure=True).status_code, 404)
            count.assert_not_called()

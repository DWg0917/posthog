from urllib.parse import urlsplit
from uuid import uuid4

from unittest.mock import patch

from django.conf import settings
from django.test import TestCase, override_settings
from django.utils import timezone

from rest_framework.test import APIClient

from posthog.models import Organization, OrganizationMembership, Team, User
from posthog.tag_management_access import tag_management_enabled
from posthog.utils import get_persisted_feature_flags_for_app_context

from products.event_definitions.backend.facade.api import get_definition_metadata
from products.event_definitions.backend.models import EventDefinition, PropertyDefinition


@override_settings(SELF_MANAGED_LOCAL_FEATURES=True, EE_AVAILABLE=False, CLOUD_DEPLOYMENT=None, DEBUG=False)
class LocalDefinitionMetadataTest(TestCase):
    def setUp(self):
        super().setUp()
        self.org = Organization.objects.create(name="Catalog")
        self.team = Team.objects.create(organization=self.org, name="Sales")
        self.user = self.add_user(self.team)
        self.client = APIClient(HTTP_HOST=urlsplit(settings.SITE_URL).netloc)
        self.client.force_authenticate(self.user)
        root = f"/api/projects/{self.team.pk}"
        self.events = f"{root}/event_definitions/"
        self.properties = f"{root}/property_definitions/"

    def add_user(self, team):
        user = User.objects.create_user(
            email=f"member-{uuid4().hex}@example.com",
            password=None,
            first_name="Example",
            current_organization=team.organization,
            current_team=team,
            is_email_verified=True,
        )
        OrganizationMembership.objects.create(
            organization=team.organization, user=user, level=OrganizationMembership.Level.OWNER
        )
        return user

    def event(self, name, team=None):
        team = team or self.team
        return EventDefinition.objects.create(team=team, project_id=team.project_id, name=name)

    def patch(self, url, **data):
        response = self.client.patch(url, data, format="json", secure=True)
        self.assertEqual(response.status_code, 200, response.content[:300])
        return response.json()

    def list_rows(self, url, **filters):
        response = self.client.get(url, filters, secure=True)
        self.assertEqual(response.status_code, 200, response.content[:300])
        return response.json()["results"]

    def test_create_and_edit_event_preserves_ingestion_fields_and_verifier(self):
        created = self.client.post(
            self.events,
            {
                "name": "Order sent",
                "description": "Package dispatched",
                "owner": self.user.pk,
                "verified": True,
                "default_columns": ["properties.warehouse", "properties.size"],
                "tags": ["dispatch"],
            },
            format="json",
            secure=True,
        )
        self.assertEqual(created.status_code, 201, created.content[:300])
        first = created.json()
        self.assertEqual(first["owner"]["id"], self.user.pk)
        self.assertEqual(first["verified_by"]["id"], self.user.pk)
        self.assertEqual(first["tags"], ["dispatch"])
        self.assertIsNone(first["last_seen_at"])
        now = timezone.now()
        EventDefinition.objects.filter(pk=first["id"]).update(created_at=now, last_seen_at=now)
        url = self.events + first["id"] + "/"
        saved = self.patch(
            url,
            verified=True,
            description="Sent to carrier",
            primary_property="warehouse",
            last_seen_at=None,
            created_at=None,
            verified_by=None,
            updated_by=None,
            tags=["logistics"],
        )
        self.assertEqual(saved["verified_at"], first["verified_at"])
        self.assertEqual(saved["updated_by"]["id"], self.user.pk)
        self.assertEqual(saved["tags"], ["logistics"])
        self.assertEqual(saved["primary_property"], "warehouse")
        self.assertEqual(EventDefinition.objects.get(pk=first["id"]).last_seen_at, now)
        rows = self.list_rows(self.events, search="Order sent", verified="true")
        self.assertEqual([row["id"] for row in rows], [first["id"]])
        self.assertEqual(rows[0]["description"], "Sent to carrier")
        self.assertEqual(rows[0]["owner"]["id"], self.user.pk)
        self.assertEqual(rows[0]["default_columns"], ["properties.warehouse", "properties.size"])
        self.assertEqual(rows[0]["verified_by"]["id"], self.user.pk)
        hidden = self.patch(url, hidden=True, owner=None)
        self.assertTrue(hidden["hidden"])
        self.assertFalse(hidden["verified"])
        self.assertIsNone(hidden["verified_at"])
        self.assertIsNone(hidden["verified_by"])
        self.assertIsNone(hidden["owner"])
        self.assertEqual(self.list_rows(self.events, exclude_hidden="true"), [])
        self.assertEqual(self.list_rows(self.events, verified="true"), [])
        EventDefinition.objects.filter(pk=first["id"]).update(scheduled_deletion_at=now)
        self.assertFalse(self.patch(url, verified=True)["hidden"])
        self.assertIsNone(EventDefinition.objects.get(pk=first["id"]).scheduled_deletion_at)

    def test_property_metadata_and_numeric_type_change_together(self):
        prop = PropertyDefinition.objects.create(
            team=self.team, project_id=self.team.project_id, name="weight", property_type="String"
        )
        url = f"{self.properties}{prop.id}/"
        initial = self.client.get(url, secure=True).json()
        self.assertFalse(initial["verified"])
        self.assertEqual(initial["description"], "")
        self.assertFalse(get_definition_metadata("property", [prop.id]))
        saved = self.patch(
            url, property_type="Numeric", description="Weight in kilograms", verified=True, tags=["mass"]
        )
        self.assertTrue(saved["is_numerical"])
        self.assertEqual(saved["verified_by"]["id"], self.user.pk)
        rows = self.list_rows(self.properties, verified="true", search="weight")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["tags"], ["mass"])
        self.assertEqual(rows[0]["description"], "Weight in kilograms")
        self.assertEqual(rows[0]["updated_by"]["id"], self.user.pk)
        self.assertFalse(self.patch(url, property_type="String", hidden=True)["verified"])
        self.assertEqual(self.list_rows(self.properties, exclude_hidden="true", search="weight"), [])
        prop.refresh_from_db()
        self.assertFalse(prop.is_numerical)

    def test_repeating_verification_does_not_transfer_credit_and_removed_owners_are_not_disclosed(self):
        event = self.event("Cart opened")
        url = f"{self.events}{event.id}/"
        original = self.patch(url, owner=self.user.id, verified=True)
        other = self.add_user(self.team)
        self.client.force_authenticate(other)
        repeated = self.patch(url, verified=True, hidden=False)
        self.assertEqual(original["verified_at"], repeated["verified_at"])
        self.assertEqual(repeated["updated_at"], original["updated_at"])
        for field in ("owner", "verified_by", "updated_by"):
            self.assertEqual(repeated[field]["id"], self.user.id)
        User.objects.filter(pk=self.user.id).update(is_active=False)
        detail = self.client.get(url, secure=True).json()
        row = self.list_rows(self.events, search=event.name)[0]
        for result in (detail, row):
            self.assertTrue(result["verified"])
            for field in ("owner", "verified_by", "updated_by"):
                self.assertIsNone(result[field])

    @override_settings(PERSISTED_FEATURE_FLAGS=["example-flag"])
    def test_local_controls_do_not_depend_on_external_rollouts(self):
        with patch("posthog.utils.posthoganalytics.feature_flag_definitions", return_value=[]):
            keys = set(get_persisted_feature_flags_for_app_context())
            expected = {"event-definitions-bulk-hide", "tag-management", "definition-usage-section"}
            self.assertTrue(expected.issubset(keys))
            self.assertIn("example-flag", keys)
            self.assertTrue(tag_management_enabled(self.user, self.team, {}))
            for deployment in (
                {"SELF_MANAGED_LOCAL_FEATURES": False},
                {"EE_AVAILABLE": True},
                {"CLOUD_DEPLOYMENT": "US"},
            ):
                with self.subTest(deployment=deployment), override_settings(**deployment):
                    self.assertFalse(expected.intersection(get_persisted_feature_flags_for_app_context()))

    def test_rejects_inaccessible_owners_conflicts_and_cross_project_writes(self):
        other = Team.objects.create(organization=Organization.objects.create(name="Other"), name="Private")
        outsider = self.add_user(other)
        event = self.event("Shipped")
        foreign = self.event("Unrelated", other)
        for body in ({"owner": outsider.pk}, {"verified": True, "hidden": True}, {"default_columns": [""]}):
            with self.subTest(body=body):
                result = self.client.patch(f"{self.events}{event.pk}/", body, format="json", secure=True)
                self.assertEqual(result.status_code, 400)
        result = self.client.patch(f"{self.events}{foreign.pk}/", {"verified": True}, format="json", secure=True)
        self.assertEqual(result.status_code, 404)
        self.assertFalse(get_definition_metadata("event", [event.pk, foreign.pk]))
        for field in ["verified", "hidden"]:
            result = self.client.post(
                f"{self.events}bulk_update_{field}/",
                {"ids": [str(event.pk), str(event.pk), str(foreign.pk)], field: True},
                format="json",
                secure=True,
            )
            self.assertEqual(result.status_code, 200, result.content[:300])
            self.assertEqual(result.json()["updated"], [{"id": str(event.pk), field: True}])
            self.assertEqual([row["id"] for row in result.json()["skipped"]], [str(foreign.pk)])
        self.assertFalse(get_definition_metadata("event", [foreign.pk]))
        row = self.client.get(f"{self.events}{event.pk}/", secure=True).json()
        self.assertTrue(row["hidden"])
        self.assertFalse(row["verified"])

    @override_settings(SELF_MANAGED_LOCAL_FEATURES=False)
    def test_plain_install_keeps_its_serializer(self):
        event = self.event("Visitor")
        url = f"{self.events}{event.pk}/"
        self.assertNotIn("verified", self.client.get(url, secure=True).json())
        self.assertEqual(self.client.patch(url, {"verified": True}, format="json", secure=True).status_code, 400)
        self.assertFalse(get_definition_metadata("event", [event.pk]))

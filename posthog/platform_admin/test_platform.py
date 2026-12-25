from datetime import timedelta
from io import StringIO
from urllib.parse import urlsplit
from uuid import uuid4

from unittest import skipUnless
from unittest.mock import patch

from django.apps import apps
from django.conf import settings
from django.core.management import call_command
from django.test import Client, RequestFactory, TestCase, override_settings
from django.utils import timezone

from posthog.models import Organization, OrganizationMembership, Team, User
from posthog.platform_admin.rules import State
from posthog.platform_admin.runtime import (
    AIUnavailable,
    ai_provider_name,
    event_rate,
    organization_policy,
    reports_allowed,
    reserve_ai_call,
)

if apps.is_installed("posthog.platform_admin"):
    from posthog.platform_admin.models import Account, AlertPolicy, AuditEntry, Operator, Plan, Rate, Usage


@skipUnless(apps.is_installed("posthog.platform_admin"), "Requires the self-managed operations console")
class TestPlatform(TestCase):
    def setUp(self) -> None:
        super().setUp()
        self.today = timezone.now().date()
        self.month = self.today.strftime("%Y-%m")
        self.host = urlsplit(settings.SITE_URL).netloc
        self.org = Organization.objects.create(name="Northwind")
        self.team = Team.objects.create(organization=self.org, name="Examples")
        self.user = User.objects.create_user(
            email=f"platform-{uuid4().hex}@example.com",
            password=None,
            first_name="Operator",
            current_organization=self.org,
            current_team=self.team,
            is_email_verified=True,
        )
        OrganizationMembership.objects.create(
            user=self.user, organization=self.org, level=OrganizationMembership.Level.OWNER
        )
        self.client = Client(HTTP_HOST=self.host)
        self.client.force_login(self.user)
        self.operator = Operator.objects.create(user=self.user, role=Operator.Role.MANAGE)
        self.plan = Plan.objects.create(
            name="Studio",
            features=["subscriptions", "local_ai"],
            monthly_events=120_000,
            monthly_ai_calls=2,
            price_fen_per_million=1299,
        )

    def send(self, path: str, revision: int = 0, **data: object):
        values = {"request_id": str(uuid4()), "revision": revision, "reason": "Test policy", **data}
        return self.client.post("/platform/actions/" + path + "/", values, secure=True)

    def assign(self, **data: object):
        defaults = {
            "plan": str(self.plan.pk),
            "starts_on": self.today.isoformat(),
            "ends_on": self.today.isoformat(),
            **data,
        }
        return self.send(f"assign/{self.org.pk}", **defaults)

    def test_operator_is_explicit_and_revocable(self) -> None:
        self.assertFalse(self.user.is_staff)
        self.assertEqual(Client(HTTP_HOST=self.host).get("/platform/", secure=True).status_code, 302)
        for role, expected in [("off", 403), ("view", 200), ("manage", 200), ("off", 403)]:
            call_command(
                "platform_operator", user_id=self.user.pk, role=role, reason="Access review", stdout=StringIO()
            )
            response = self.client.get("/platform/", secure=True)
            self.assertEqual(response.status_code, expected)
            if role == "view":
                self.assertNotContains(response, "创建企业")
                self.assertEqual(self.client.get("/platform/actions/plan/", secure=True).status_code, 403)
                self.assertEqual(self.assign().status_code, 403)
                self.assertEqual(
                    self.client.post(f"/platform/usage/{self.org.pk}/export/", secure=True).status_code, 403
                )
            if role == "manage":
                self.assertContains(response, "创建企业")
        self.assertEqual(AuditEntry.objects.filter(operation="operator", target=f"User #{self.user.pk}").count(), 4)
        self.assertFalse(Account.objects.filter(organization=self.org).exists())

    def test_session_authentication_and_csrf(self) -> None:
        self.assertEqual(
            self.client.get("/platform/", secure=True, HTTP_AUTHORIZATION="Bearer example").status_code, 403
        )
        with patch("posthog.platform_admin.access.is_impersonated_session", return_value=True):
            self.assertEqual(self.client.get("/platform/", secure=True).status_code, 403)
        client = Client(enforce_csrf_checks=True, HTTP_HOST=self.host)
        client.force_login(self.user)
        self.assertEqual(client.post("/platform/actions/plan/", {}, secure=True).status_code, 403)
        self.assertEqual(client.get("/platform/actions/create/", secure=True).status_code, 200)
        with override_settings(SELF_MANAGED_LOCAL_FEATURES=False):
            self.assertEqual(self.client.get("/platform/", secure=True).status_code, 404)

    def test_pages_render_and_do_not_cache(self) -> None:
        with patch("posthog.platform_admin.system.services", return_value={"checks": [("Cache", True)]}):
            for path in [
                "",
                "organizations/",
                "plans/",
                "subscriptions/",
                "usage/",
                "billing/",
                "ai/",
                "system/",
                "audit/",
                f"organizations/{self.org.pk}/",
                "actions/plan/",
                "actions/create/",
                "actions/alerts/",
                f"actions/assign/{self.org.pk}/",
                f"actions/ai/{self.org.pk}/",
                f"actions/price/{self.org.pk}/",
            ]:
                with self.subTest(path=path):
                    page = self.client.get("/platform/" + path, secure=True)
                    self.assertEqual(page.status_code, 200)
                    self.assertIn("no-store", page.headers["Cache-Control"])
                    self.assertContains(page, "订阅管理")
        self.assertContains(self.client.get("/platform/organizations/?q=Northwind", secure=True), self.org.name)
        self.assertNotContains(self.client.get("/platform/organizations/?q=NoMatch", secure=True), self.org.name)
        self.assertEqual(self.client.get("/platform/billing/?month=9999-10", secure=True).status_code, 400)
        self.assertEqual(self.client.get("/platform/audit/?org=invalid", secure=True).status_code, 400)
        self.assertEqual(self.client.get("/platform/unknown/", secure=True).status_code, 404)

    def test_entitlement_changes_include_today_and_keep_identity_controls(self) -> None:
        self.assertTrue(self.org.is_feature_available("paths_advanced"))
        self.assertEqual(self.assign().status_code, 302)
        self.assertFalse(self.org.is_feature_available("paths_advanced"))
        self.assertTrue(reports_allowed(self.team.pk))
        self.assertEqual(organization_policy(self.org.id).state, State.ACTIVE)
        self.assertEqual(self.send(f"renew/{self.org.pk}", 1, ends_on=self.today.isoformat()).status_code, 400)
        tomorrow = (self.today + timedelta(days=1)).isoformat()
        self.assertEqual(self.send(f"renew/{self.org.pk}", 1, ends_on=tomorrow).status_code, 302)
        self.assertEqual(self.send(f"cancel/{self.org.pk}", 2, confirm="wrong").status_code, 400)
        self.assertEqual(self.send(f"cancel/{self.org.pk}", 2, confirm=self.org.name).status_code, 302)
        self.assertFalse(reports_allowed(self.team.pk))
        self.assertTrue(self.org.is_feature_available("role_based_access"))
        self.assertTrue(self.org.is_feature_available("saml"))
        self.assertEqual(organization_policy(self.org.id).state, State.CANCELLED)
        self.assertEqual(self.send(f"renew/{self.org.pk}", 3, indefinite=True).status_code, 400)
        self.assertEqual(AuditEntry.objects.filter(organization_id=self.org.pk).count(), 3)

    def test_renewal_needs_an_explicit_term_and_keeps_dates_visible(self) -> None:
        self.assertEqual(self.assign().status_code, 302)
        path = f"renew/{self.org.pk}"
        page = self.client.get("/platform/subscriptions/?status=expiring", secure=True)
        self.assertContains(page, f"/platform/actions/{path}/")
        self.assertContains(self.client.get(f"/platform/actions/{path}/", secure=True), self.today.isoformat())
        self.assertEqual(self.send(path, 1, ends_on="").status_code, 400)
        tomorrow = (self.today + timedelta(days=1)).isoformat()
        self.assertEqual(self.send(path, 1, ends_on=tomorrow, indefinite=True).status_code, 400)
        self.assertEqual(Account.objects.get(organization=self.org).ends_on, self.today)
        self.assertEqual(self.send(path, 1, indefinite=True).status_code, 302)
        self.assertIsNone(Account.objects.get(organization=self.org).ends_on)
        self.assertNotContains(self.client.get("/platform/subscriptions/", secure=True), f"/platform/actions/{path}/")
        self.assertEqual(AuditEntry.objects.filter(operation="renew").count(), 1)

    def test_scheduled_expired_and_archived(self) -> None:
        tomorrow = (self.today + timedelta(days=1)).isoformat()
        self.assertEqual(self.assign(starts_on=tomorrow, ends_on="").status_code, 302)
        self.assertEqual(organization_policy(self.org.pk).state, State.SCHEDULED)
        self.assertFalse(reports_allowed(self.team.pk))
        Account.objects.filter(organization=self.org).update(
            starts_on=self.today - timedelta(days=3), ends_on=self.today - timedelta(days=1)
        )
        self.assertEqual(organization_policy(self.org.pk).state, State.EXPIRED)
        self.assertFalse(reports_allowed(self.team.pk))
        self.assertEqual(self.send(f"renew/{self.org.pk}", 1, ends_on=tomorrow).status_code, 302)
        self.assertEqual(self.send(f"archive/{self.plan.pk}", 1, confirm=self.plan.name).status_code, 302)
        self.assertEqual(self.assign(revision=2).status_code, 400)
        self.assertTrue(reports_allowed(self.team.pk))
        self.assertEqual(self.send(f"restore/{self.plan.pk}", 2, confirm=self.plan.name).status_code, 302)

    def test_stale_edits_and_replays_are_atomic(self) -> None:
        request_id = str(uuid4())
        self.assertEqual(self.assign(request_id=request_id).status_code, 302)
        self.assertEqual(self.assign(request_id=request_id, revision=1).status_code, 400)
        self.assertEqual(self.send(f"price/{self.org.pk}", price="1.20", month=self.month).status_code, 400)
        self.assertFalse(Rate.objects.filter(account_id=self.org.pk).exists())
        self.assertEqual(AuditEntry.objects.filter(request_id=request_id).count(), 1)
        self.assertEqual(Account.objects.get(organization=self.org).revision, 1)

    def test_create_organization_preserves_users_current_project_and_consent(self) -> None:
        payload = {
            "name": "Example offices",
            "owner": self.user.email,
            "project": "New project",
            "plan": str(self.plan.pk),
            "starts_on": self.today.isoformat(),
            "apply_price": True,
        }
        self.assertEqual(self.send("create", **payload).status_code, 302)
        self.user.refresh_from_db()
        self.assertEqual(self.user.current_team_id, self.team.pk)
        created = Organization.objects.get(name="Example offices")
        self.assertFalse(created.is_ai_data_processing_approved)
        self.assertFalse(created.is_ai_training_opted_in)
        self.assertEqual(created.members.get().id, self.user.pk)
        self.assertEqual(Team.objects.get(organization=created).name, "New project")
        self.assertEqual(event_rate(created.pk, self.month), 1299)
        self.assertEqual(self.send("create", **payload).status_code, 400)

    def test_plan_features_are_allowlisted_and_audited(self) -> None:
        data = {"name": "Sample", "options": ["subscriptions", "bad-option"], "price": "1.11"}
        self.assertEqual(self.send("plan", **data).status_code, 400)
        self.assertFalse(Plan.objects.filter(name="Sample").exists())
        data["options"] = ["subscriptions"]
        self.assertEqual(self.send("plan", **data).status_code, 302)
        self.assertEqual(Plan.objects.get(name="Sample").price_fen_per_million, 111)
        self.assertEqual(AuditEntry.objects.get(target="Sample").after["features"], ["subscriptions"])
        self.assertEqual(self.send("plan", **data).status_code, 400)

    def test_only_other_organizations_can_be_suspended(self) -> None:
        other = Organization.objects.create(name="Warehouse")
        team = Team.objects.create(organization=other)
        self.assertNotContains(
            self.client.get(f"/platform/organizations/{self.org.pk}/", secure=True), f"/actions/disable/{self.org.pk}/"
        )
        self.assertContains(
            self.client.get(f"/platform/organizations/{other.pk}/", secure=True), f"/actions/disable/{other.pk}/"
        )
        self.assertEqual(self.send(f"disable/{self.org.pk}", confirm=self.org.name).status_code, 400)
        self.assertEqual(self.send(f"disable/{other.pk}", confirm=other.name).status_code, 302)
        self.assertFalse(reports_allowed(team.pk))
        self.assertEqual(self.send(f"enable/{other.pk}", 1, confirm=other.name).status_code, 302)
        self.assertTrue(reports_allowed(team.pk))
        self.assertTrue(Organization.objects.get(pk=self.org.pk).is_active)

    @override_settings(SELF_MANAGED_AI_PROVIDER="fixture", SELF_MANAGED_AI_MODEL="lab-chat-fixture")
    def test_demo_name_requires_the_isolated_model(self) -> None:
        self.assertEqual(ai_provider_name(self.org.id), ("本地模拟模型", True))
        with override_settings(SELF_MANAGED_AI_PROVIDER="deepseek"):
            self.assertEqual(ai_provider_name(self.org.id), ("DeepSeek", False))
        with override_settings(SELF_MANAGED_AI_PROVIDER="openai", SELF_MANAGED_AI_MODEL="gpt-4.1-mini"):
            self.assertEqual(ai_provider_name(self.org.id), ("OpenAI", False))

    @override_settings(SELF_MANAGED_AI_PROVIDER="deepseek", SELF_MANAGED_AI_ROUTES=["qwen:qwen-test"])
    def test_ai_limits_and_routes_require_consent(self) -> None:
        self.assertEqual(self.assign().status_code, 302)
        self.assertEqual(self.send(f"ai/{self.org.pk}", 1, ai_route="qwen:unknown").status_code, 400)
        self.assertEqual(
            self.send(f"ai/{self.org.pk}", 1, ai_route="qwen:qwen-test", ai_enabled=True, ai_limit=1).status_code, 302
        )
        self.assertEqual(ai_provider_name(self.org.id), ("通义千问", False))
        Organization.objects.filter(pk=self.org.pk).update(is_ai_data_processing_approved=False)
        with self.assertRaises(AIUnavailable):
            reserve_ai_call(self.team.pk)
        Organization.objects.filter(pk=self.org.pk).update(is_ai_data_processing_approved=True)
        self.assertEqual(reserve_ai_call(self.team.pk, report=True), "managed:qwen:qwen-test")
        with self.assertRaises(AIUnavailable):
            reserve_ai_call(self.team.pk)
        self.assertEqual(Usage.objects.get(organization=self.org).ai_calls, 1)
        self.assertEqual(self.send(f"ai/{self.org.pk}", 2, ai_enabled=False).status_code, 302)
        self.assertEqual(organization_policy(self.org.pk).ai_limit, 0)

    def test_price_and_estimate_preserve_ai_usage(self) -> None:
        self.assertEqual(self.assign(apply_price=True).status_code, 302)
        self.assertEqual(self.send(f"price/{self.org.pk}", 1, month="0000-01", price="0").status_code, 400)
        self.assertEqual(self.send(f"price/{self.org.pk}", 1, month=self.month, price="5.41").status_code, 302)
        self.assertEqual(event_rate(self.org.pk, self.month), 541)
        root = f"/platform/usage/{self.org.pk}/"
        self.assertEqual(self.client.post(root + "export/", {"month": self.month}, secure=True).status_code, 400)
        Usage.objects.create(organization=self.org, month=self.today.replace(day=1), ai_calls=2)
        with patch("posthog.entitlements.local_event_counts.count_events", return_value=[(self.team.pk, 1_000_000)]):
            self.assertEqual(self.client.post(root + "refresh/", {"month": self.month}, secure=True).status_code, 302)
        result = self.client.post(root + "export/", {"month": self.month}, secure=True)
        self.assertEqual(result.status_code, 200)
        data = result.json()
        self.assertEqual(data["organization_id"], str(self.org.pk))
        self.assertTrue(data["estimate_only"])
        self.assertEqual(data["ai_calls"], 2)
        self.assertEqual(data["amount_fen"], 541 * self.today.day)
        self.assertEqual(data["events_by_team"], {str(self.team.pk): self.today.day * 1_000_000})

    def test_unavailable_replay_exports_cannot_start_rendering(self) -> None:
        from unittest.mock import AsyncMock

        from products.exports.backend.facade.exporters import AssetRenderer

        self.assertEqual(self.assign().status_code, 302)
        start = AsyncMock()
        renderer = AssetRenderer(start=start, timeout=timedelta(minutes=5))
        for fmt in ("video/mp4", "video/webm", "image/gif"):
            payload = {"export_format": fmt, "export_context": {"session_recording_id": str(uuid4())}}
            with (
                self.subTest(fmt=fmt),
                patch("products.exports.backend.api.exports.get_asset_renderer", return_value=renderer),
            ):
                result = self.client.post(
                    f"/api/projects/{self.team.pk}/exports", payload, content_type="application/json", secure=True
                )
                self.assertEqual(result.status_code, 403)
                self.assertIn("does not include video exports", result.json()["detail"])
        start.assert_not_awaited()

    def test_billing_catalog_and_console_link_track_access(self) -> None:
        from posthog.platform_admin.access import billing_context

        request = RequestFactory().get("/", secure=True)
        request.user = self.user
        request.session = self.client.session
        url = f"/api/organizations/{self.org.pk}/billing/"
        self.assertFalse(self.client.get(url, secure=True).json()["has_active_subscription"])
        self.assertEqual(self.assign().status_code, 302)
        catalog = self.client.get(url, secure=True).json()
        self.assertTrue(catalog["has_active_subscription"])
        self.assertEqual(catalog["billing_plan"], self.plan.name)
        context = billing_context(request, str(self.org.pk))
        self.assertTrue(context["operator"])
        self.assertEqual(context["state"], "active")
        self.assertEqual(context["ends_on"], self.today.isoformat())
        self.assertEqual(self.send(f"cancel/{self.org.pk}", 1, confirm=self.org.name).status_code, 302)
        self.assertFalse(self.client.get(url, secure=True).json()["has_active_subscription"])
        self.operator.delete()
        context = billing_context(request, str(self.org.pk))
        self.assertFalse(context["operator"])
        self.assertEqual(context["state"], "cancelled")

    def test_ai_denial_does_not_consume_quota_or_fall_back_to_a_different_provider(self) -> None:
        with self.assertRaises(AIUnavailable):
            reserve_ai_call(None)
        self.assertEqual(self.assign().status_code, 302)
        Account.objects.filter(organization=self.org).update(ai_route="qwen:removed")
        with override_settings(SELF_MANAGED_AI_ROUTES=[]), self.assertRaises(AIUnavailable):
            reserve_ai_call(self.team.pk)
        self.assertFalse(Usage.objects.filter(organization=self.org).exists())
        Account.objects.filter(organization=self.org).update(ai_route="", ai_limit=3)
        for _ in range(2):
            reserve_ai_call(self.team.pk)
        with self.assertRaises(AIUnavailable):
            reserve_ai_call(self.team.pk, report=True)
        self.assertEqual(Usage.objects.get(organization=self.org).ai_calls, 2)

    def test_rejected_audit_rolls_back_a_policy_change(self) -> None:
        from django.db import IntegrityError

        with patch.object(AuditEntry.objects, "create", side_effect=IntegrityError("test failure")):
            self.assertEqual(self.assign(apply_price=True).status_code, 400)
        self.assertFalse(Account.objects.filter(organization=self.org).exists())
        self.assertFalse(Rate.objects.filter(account_id=self.org.pk).exists())

    def test_alert_policy_changes_validate_ranges(self) -> None:
        self.assertEqual(self.send("alerts", usage_percent=0, expiry_days=1).status_code, 400)
        self.assertEqual(self.send("alerts", usage_percent=92, expiry_days=10).status_code, 302)
        self.assertEqual(AlertPolicy.objects.get(pk=1).usage_percent, 92)

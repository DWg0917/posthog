import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from unittest import skipUnless
from unittest.mock import patch

from django.apps import apps
from django.conf import settings
from django.contrib.auth.models import AnonymousUser
from django.contrib.sessions.middleware import SessionMiddleware
from django.test import RequestFactory, TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from defusedxml.ElementTree import fromstring
from rest_framework.test import APIClient
from social_django.utils import load_backend, load_strategy

from posthog.api.oidc import MultitenantOIDCAuth
from posthog.api.organization_domain import OrganizationDomainSerializer
from posthog.api.scim.utils import disable_scim_for_config, enable_scim_for_config, regenerate_scim_token_for_config
from posthog.models import Organization, OrganizationMembership, User
from posthog.models.identity_provider_config import ConfigScope, DomainScope, IdentityProviderConfig
from posthog.models.organization_domain import OrganizationDomain
from posthog.models.scim_request_log import SCIMRequestLog
from posthog.utils import get_can_create_org, get_instance_available_sso_providers

from products.access_control.backend.models.role import RoleMembership


@skipUnless(apps.is_installed("posthog.local_access"), "Requires the self-managed access application")
class LocalIdentityTest(TestCase):
    def setUp(self):
        super().setUp()
        self.org = Organization.objects.create(name="Example lab")
        self.domain = OrganizationDomain.objects.create(
            organization=self.org, domain=f"{uuid4().hex}.example.com", verified_at=timezone.now()
        )
        self.email = f"reader@{self.domain.domain}"
        self.host = urlsplit(settings.SITE_URL).netloc
        self.api = APIClient(HTTP_HOST=self.host)

    def test_domain_enforcement_needs_both_verification_and_a_configured_provider(self):
        self.domain.sso_enforcement = "oidc"
        self.domain.save(update_fields=["sso_enforcement"])
        enforcement = OrganizationDomain.objects.get_sso_enforcement_for_email_address
        self.assertIsNone(enforcement(self.email))
        IdentityProviderConfig.objects.create(
            organization=self.org,
            domain_scope=DomainScope.ALL,
            config_scope=ConfigScope.OIDC,
            oidc_issuer_url="https://idp.example.com",
            oidc_client_id="example",
            oidc_credentials={"client_secret": uuid4().hex},
        )
        self.assertEqual(enforcement(self.email), "oidc")
        self.assertIsNone(enforcement(self.email, Organization.objects.create(name="Another lab")))
        self.assertIsNone(enforcement("visitor@example.com"))
        self.domain.verified_at = None
        self.domain.save(update_fields=["verified_at"])
        self.assertIsNone(enforcement(self.email))

    def test_sso_enforcement_rejects_an_unconfigured_provider_or_missing_email_delivery(self):
        def errors(provider: str):
            serializer = OrganizationDomainSerializer(
                self.domain,
                data={"sso_enforcement": provider},
                partial=True,
                context={"view": SimpleNamespace(organization=self.org)},
            )
            serializer.is_valid()
            return serializer.errors

        self.assertEqual(errors("unconfigured")["sso_enforcement"][0].code, "provider_required")
        self.assertEqual(errors("oidc")["sso_enforcement"][0].code, "provider_required")
        IdentityProviderConfig.objects.create(
            organization=self.org,
            domain_scope=DomainScope.ALL,
            config_scope=ConfigScope.OIDC,
            oidc_issuer_url="https://idp.example.com",
            oidc_client_id="example",
            oidc_credentials={"client_secret": uuid4().hex},
        )
        with self.settings(EMAIL_ENABLED=False):
            self.assertEqual(errors("oidc")["sso_enforcement"][0].code, "email_required")
            self.domain.sso_enforcement = "oidc"
            self.assertEqual(errors(""), {})
        self.domain.sso_enforcement = ""
        with self.settings(EMAIL_ENABLED=True, EMAIL_HOST="smtp.example.com"):
            self.assertEqual(errors("oidc"), {})

    def test_oidc_login_binds_the_organization_and_uses_the_matching_issuer(self):
        issuer = "https://idp.example.com"
        config = IdentityProviderConfig.objects.create(
            organization=self.org,
            domain_scope=DomainScope.ALL,
            config_scope=ConfigScope.OIDC,
            oidc_issuer_url=issuer,
            oidc_client_id="example",
            oidc_credentials={"client_secret": uuid4().hex},
        )
        discovery = {
            "issuer": issuer,
            "authorization_endpoint": issuer + "/authorize",
            "token_endpoint": issuer + "/token",
            "jwks_uri": issuer + "/keys",
            "userinfo_endpoint": issuer + "/userinfo",
        }
        with patch.object(MultitenantOIDCAuth, "get_json", return_value=discovery) as fetch:
            response = self.api.get("/login/oidc/", {"email": self.email}, secure=True)
        fetch.assert_called_once_with(issuer + "/.well-known/openid-configuration")
        self.assertEqual(response.status_code, 302)
        redirect = urlsplit(response["Location"])
        self.assertEqual(redirect.hostname, "idp.example.com")
        params = parse_qs(redirect.query)
        self.assertEqual(params["client_id"], ["example"])
        self.assertEqual(params["redirect_uri"], [settings.SITE_URL + "/complete/oidc/"])
        self.assertTrue(params["state"])
        self.assertTrue(params["nonce"])
        self.assertEqual(self.api.session["oidc_config_id"], str(config.pk))
        self.assertEqual(self.api.session["oidc_organization_id"], str(self.org.pk))
        with patch.object(
            MultitenantOIDCAuth, "get_json", return_value={**discovery, "issuer": "https://other.example.com"}
        ):
            refused = self.api.get("/login/oidc/", {"email": self.email}, secure=True)
        self.assertNotEqual(urlsplit(refused["Location"]).hostname, "idp.example.com")
        self.assertIn("improperly_configured_sso", refused["Location"])

    def test_authentication_backends_publish_strict_saml_metadata(self):
        request = RequestFactory().get(reverse("saml_metadata"), secure=True, HTTP_HOST=self.host)
        SessionMiddleware(lambda request: None).process_request(request)
        strategy = load_strategy(request)
        oidc = load_backend(strategy, "oidc", redirect_uri=reverse("social:complete", args=("oidc",)))
        self.assertEqual(oidc.name, "oidc")
        callback = reverse("social:complete", args=("saml",))
        saml = load_backend(strategy, "saml", redirect_uri=callback)
        config = saml.generate_saml_config()
        self.assertTrue(config["strict"])
        self.assertFalse(config["debug"])
        self.assertTrue(config["security"]["rejectDeprecatedAlgorithm"])
        xml, errors = saml.generate_metadata_xml()
        self.assertEqual(errors, [])
        root = fromstring(xml)
        self.assertEqual(root.attrib["entityID"], settings.SITE_URL)
        self.assertEqual(root.find(".//{*}AssertionConsumerService").attrib["Location"], settings.SITE_URL + callback)
        self.assertEqual(root.find(".//{*}SPSSODescriptor").attrib["WantAssertionsSigned"], "true")

    def test_only_an_organization_admin_can_download_metadata(self):
        url = reverse("saml_metadata")
        self.assertIn(self.api.get(url, secure=True).status_code, (401, 403))
        user = User.objects.create_user(
            email=self.email, first_name="Example", password=None, current_organization=self.org
        )
        member = OrganizationMembership.objects.create(
            user=user, organization=self.org, level=OrganizationMembership.Level.MEMBER
        )
        self.api.force_authenticate(user)
        self.assertEqual(self.api.get(url, secure=True).status_code, 403)
        member.level = OrganizationMembership.Level.ADMIN
        member.save(update_fields=["level"])
        response = self.api.get(url, secure=True)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(fromstring(response.content).attrib["entityID"], settings.SITE_URL)

    @override_settings(DEBUG=False, E2E_TESTING=False, DEMO=False, MULTI_ORG_ENABLED=True)
    def test_additional_organizations_require_an_active_person_and_opt_in(self):
        self.assertFalse(get_can_create_org(AnonymousUser()))
        user = User(email=self.email, first_name="Example")
        self.assertTrue(get_can_create_org(user))
        with self.settings(MULTI_ORG_ENABLED=False):
            self.assertFalse(get_can_create_org(user))
        user.is_active = False
        self.assertFalse(get_can_create_org(user))

    def test_google_requires_both_credentials(self):
        with self.settings(SOCIAL_AUTH_GOOGLE_OAUTH2_KEY="example", SOCIAL_AUTH_GOOGLE_OAUTH2_SECRET=""):
            self.assertFalse(get_instance_available_sso_providers()["google-oauth2"])
            with self.settings(SOCIAL_AUTH_GOOGLE_OAUTH2_SECRET=uuid4().hex):
                self.assertTrue(get_instance_available_sso_providers()["google-oauth2"])

    def test_directory_tokens_are_scoped_rotatable_and_require_domain_verification(self):
        config = IdentityProviderConfig.objects.create(
            organization=self.org, domain_scope=DomainScope.ALL, config_scope=ConfigScope.SCIM
        )
        original = enable_scim_for_config(config)
        self.api.credentials(HTTP_AUTHORIZATION=f"Bearer {original}")
        self.assertEqual(self.api.get(f"/scim/v2/{config.scim_slug}/Users", secure=True).status_code, 200)
        self.assertEqual(self.api.get("/scim/v2/Users", secure=True).status_code, 200)
        other = Organization.objects.create(name="Other lab")
        OrganizationDomain.objects.create(
            organization=other, domain=f"{uuid4().hex}.example.com", verified_at=timezone.now()
        )
        separate = IdentityProviderConfig.objects.create(
            organization=other, domain_scope=DomainScope.ALL, config_scope=ConfigScope.SCIM
        )
        enable_scim_for_config(separate)
        self.assertEqual(self.api.get(f"/scim/v2/{separate.scim_slug}/Users", secure=True).status_code, 403)
        replacement = regenerate_scim_token_for_config(config)
        self.assertEqual(self.api.get("/scim/v2/Users", secure=True).status_code, 403)
        self.api.credentials(HTTP_AUTHORIZATION=f"Bearer {replacement}")
        self.assertEqual(self.api.get("/scim/v2/Users", secure=True).status_code, 200)
        self.domain.verified_at = None
        self.domain.save(update_fields=["verified_at"])
        self.assertEqual(self.api.get("/scim/v2/Users", secure=True).status_code, 403)
        disable_scim_for_config(config)
        self.domain.verified_at = timezone.now()
        self.domain.save(update_fields=["verified_at"])
        self.assertEqual(self.api.get("/scim/v2/Users", secure=True).status_code, 403)
        logs = list(
            SCIMRequestLog.objects.filter(identity_provider_config=config).values_list("request_headers", flat=True)
        )
        self.assertGreaterEqual(len(logs), 3)
        self.assertTrue(all(token not in json.dumps(logs) for token in (original, replacement)))

    def test_directory_provisioning_updates_roles_without_deactivating_another_organization(self):
        config = IdentityProviderConfig.objects.create(
            organization=self.org, domain_scope=DomainScope.ALL, config_scope=ConfigScope.SCIM
        )
        self.api.credentials(HTTP_AUTHORIZATION=f"Bearer {enable_scim_for_config(config)}")
        root = f"/scim/v2/{config.scim_slug}"
        payload = {
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
            "userName": self.email,
            "active": True,
            "emails": [{"value": self.email, "primary": True}],
            "name": {"givenName": "Example", "familyName": "Reader"},
        }
        response = self.api.post(root + "/Users", payload, format="json", secure=True)
        self.assertEqual(response.status_code, 201)
        user = User.objects.get(email=self.email)
        self.assertEqual(
            OrganizationMembership.objects.get(organization=self.org, user=user).level,
            OrganizationMembership.Level.MEMBER,
        )
        group = {
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"],
            "displayName": "Readers",
            "members": [{"value": str(user.pk)}],
        }
        response = self.api.post(root + "/Groups", group, format="json", secure=True)
        self.assertEqual(response.status_code, 201)
        roles = RoleMembership.objects.filter(user=user, role__organization=self.org)
        self.assertTrue(roles.filter(role__name="Readers").exists())
        other = Organization.objects.create(name="Other lab")
        OrganizationMembership.objects.create(organization=other, user=user)
        self.assertEqual(self.api.delete(f"{root}/Users/{user.pk}", secure=True).status_code, 204)
        self.assertFalse(roles.exists())
        self.assertFalse(OrganizationMembership.objects.filter(organization=self.org, user=user).exists())
        self.assertTrue(OrganizationMembership.objects.filter(organization=other, user=user).exists())
        user.refresh_from_db()
        self.assertTrue(user.is_active)

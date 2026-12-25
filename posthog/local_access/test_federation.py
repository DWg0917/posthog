import re
import json
import time
import zlib
import base64
import hashlib
import secrets
from datetime import UTC, datetime, timedelta
from email.utils import parseaddr
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from unittest import skipUnless
from unittest.mock import patch

from django.apps import apps
from django.conf import settings
from django.core import mail
from django.test import Client, TestCase, override_settings
from django.utils import timezone

import jwt
import requests
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from defusedxml.ElementTree import fromstring
from lxml import etree
from lxml.builder import ElementMaker
from onelogin.saml2.utils import OneLogin_Saml2_Utils
from rest_framework.exceptions import AuthenticationFailed
from social_django.models import UserSocialAuth

from posthog.api.id_jag import ID_JAG_TOKEN_TYPE, JWT_BEARER_GRANT_TYPE
from posthog.auth import IDJagAccessTokenAuthentication
from posthog.constants import AvailableFeature
from posthog.models import Organization, OrganizationMembership, User
from posthog.models.identity_provider_config import ConfigScope, DomainScope, IdentityProviderConfig
from posthog.models.oauth import OAuthApplication
from posthog.models.organization_domain import OrganizationDomain
from posthog.settings.utils import generate_rsa_private_key_pem
from posthog.utils import get_persisted_feature_flags_for_app_context

ISSUER = "https://idp.example.com"
ASSERTION_NS = "urn:oasis:names:tc:SAML:2.0:assertion"
PROTOCOL_NS = "urn:oasis:names:tc:SAML:2.0:protocol"


@skipUnless(apps.is_installed("posthog.local_access"), "Requires the self-managed access application")
@override_settings(
    EMAIL_ENABLED=True,
    EMAIL_HOST="mail.example.com",
    EMAIL_DEFAULT_FROM="login@example.com",
    EMAIL_BACKEND="django.core.mail.backends.locmem.EmailBackend",
    POSTHOG_TRANSACTIONAL_EMAIL_API_KEY="",
)
class FederatedSignInTest(TestCase):
    def setUp(self):
        super().setUp()
        self.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.org = Organization.objects.create(name="Example lab")
        self.domain = OrganizationDomain.objects.create(
            organization=self.org, domain=f"{uuid4().hex}.example.com", verified_at=timezone.now()
        )
        self.address = f"member@{self.domain.domain}"
        self.user = User.objects.create_user(
            email=self.address,
            first_name="Example",
            password=None,
            is_email_verified=True,
            current_organization=self.org,
        )
        OrganizationMembership.objects.create(organization=self.org, user=self.user)
        self.subject = f"member-{uuid4().hex}"
        self.client = Client(HTTP_HOST=urlsplit(settings.SITE_URL).netloc)
        mail.outbox = []
        notifications = patch("posthog.api.authentication._notify_social_login")
        notifications.start()
        self.addCleanup(notifications.stop)

    def test_xaa_requires_an_https_origin_and_a_signing_key(self):
        with (
            self.settings(PERSISTED_FEATURE_FLAGS=[]),
            patch("posthog.utils.posthoganalytics.feature_flag_definitions", return_value=[]),
        ):
            key = generate_rsa_private_key_pem()
            for origin, material, expected in (
                ("https://app.example.com", key, True),
                ("http://app.example.com", key, False),
                ("https://app.example.com", "", False),
            ):
                with (
                    self.subTest(origin=origin, expected=expected),
                    self.settings(SITE_URL=origin, OIDC_RSA_PRIVATE_KEY=material),
                ):
                    self.assertEqual(self.org.is_feature_available(AvailableFeature.XAA_AUTHENTICATION), expected)
                    self.assertEqual("xaa-authentication" in get_persisted_feature_flags_for_app_context(), expected)

    @override_settings(SITE_URL="https://app.example.com", ALLOWED_HOSTS=["app.example.com"])
    def test_xaa_exchange_is_scoped_to_the_client_and_current_membership(self):
        site = settings.SITE_URL
        secret = secrets.token_urlsafe(32)
        app = OAuthApplication.objects.create(
            name="Example reporting client",
            client_id=uuid4().hex,
            client_secret=secret,
            client_type=OAuthApplication.CLIENT_CONFIDENTIAL,
            authorization_grant_type=OAuthApplication.GRANT_AUTHORIZATION_CODE,
            redirect_uris="https://client.example.com/callback",
            algorithm="RS256",
            scopes=["feature_flag:read"],
        )
        IdentityProviderConfig.objects.create(
            name="Example issuer",
            organization=self.org,
            config_scope=ConfigScope.ID_JAG,
            domain_scope=DomainScope.ALL,
            id_jag_issuer_url=ISSUER,
            id_jag_allowed_clients=[app.client_id],
        )
        now = int(time.time())

        def exchange(jti: str):
            assertion = jwt.encode(
                {
                    "iss": ISSUER,
                    "sub": self.subject,
                    "email": self.address,
                    "email_verified": True,
                    "aud": site,
                    "resource": site,
                    "client_id": app.client_id,
                    "jti": jti,
                    "iat": now,
                    "nbf": now,
                    "exp": now + 120,
                    "scope": "feature_flag:read feature_flag:write",
                },
                self.key,
                algorithm="RS256",
                headers={"typ": ID_JAG_TOKEN_TYPE},
            )
            return self.client.post(
                "/oauth/token",
                data={
                    "client_id": app.client_id,
                    "client_secret": secret,
                    "grant_type": JWT_BEARER_GRANT_TYPE,
                    "assertion": assertion,
                },
                content_type="application/json",
                secure=True,
                HTTP_HOST="app.example.com",
            )

        with (
            self.settings(OIDC_RSA_PRIVATE_KEY=generate_rsa_private_key_pem()),
            patch("posthog.api.id_jag._get_jwks_client") as keys,
        ):
            keys.return_value.get_signing_key_from_jwt.return_value.key = self.key.public_key()
            jti = uuid4().hex
            response = exchange(jti)
            self.assertEqual(response.status_code, 200)
            body = response.json()
            self.assertEqual(body["scope"], "feature_flag:read")
            token = body["access_token"]
            verified = IDJagAccessTokenAuthentication.verify_access_token(token)
            self.assertEqual(verified.organization_id, str(self.org.pk))
            self.assertEqual(verified.user.pk, self.user.pk)
            self.assertEqual(verified.scopes, ["feature_flag:read"])
            self.assertEqual(exchange(jti).status_code, 400)
            other = Organization.objects.create(name="Separate organization")
            OrganizationMembership.objects.create(organization=other, user=self.user)
            OrganizationMembership.objects.filter(organization=self.org, user=self.user).delete()
            with self.assertRaises(AuthenticationFailed):
                IDJagAccessTokenAuthentication.verify_access_token(token)
            self.assertEqual(exchange(uuid4().hex).status_code, 400)

    def begin(self, kind: ConfigScope, **fields):
        IdentityProviderConfig.objects.create(
            organization=self.org, config_scope=kind, domain_scope=DomainScope.ALL, **fields
        )
        self.domain.sso_enforcement = kind
        self.domain.save(update_fields=["sso_enforcement"])
        self.assertEqual(OrganizationDomain.objects.get_sso_enforcement_for_email_address(self.address), kind)
        start = self.client.get(f"/login/{kind}/", {"email": self.address}, secure=True)
        self.assertEqual(start.status_code, 302)
        destination = urlsplit(start["Location"])
        self.assertEqual(destination.hostname, "idp.example.com")
        return parse_qs(destination.query)

    def confirm_mailbox(self, response, kind: ConfigScope):
        self.assertEqual(response.status_code, 302)
        self.assertIn("code_verification_pending", parse_qs(urlsplit(response["Location"]).query))
        self.assertNotIn("_auth_user_id", self.client.session)
        identities = UserSocialAuth.objects.filter(user=self.user, provider=kind)
        self.assertFalse(identities.exists())
        self.assertEqual(len(mail.outbox), 1)
        message = mail.outbox[0]
        self.assertEqual([parseaddr(to)[1] for to in message.to], [self.address])
        html = " ".join(part[0] for part in message.alternatives if part[1] == "text/html")
        codes = re.findall(r">\s*(\d{6})\s*<", html)
        self.assertEqual(len(codes), 1)
        complete = self.client.post("/api/login/code-based-verification/", {"code": codes[0]}, secure=True)
        self.assertEqual(complete.status_code, 200)
        self.assertEqual(self.client.session["_auth_user_id"], str(self.user.pk))
        self.assertTrue(self.client.session["_auth_user_backend"].startswith("posthog.api."))
        self.assertEqual(identities.count(), 1)

    def test_saml_sign_in_with_an_ephemeral_signing_certificate(self):
        now = datetime.now(UTC)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "idp.example.com")])
        cert = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(self.key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(hours=1))
            .sign(self.key, hashes.SHA256())
            .public_bytes(serialization.Encoding.PEM)
            .decode()
        )
        query = self.begin(ConfigScope.SAML, saml_entity_id=ISSUER, saml_acs_url=ISSUER + "/sso", saml_x509_cert=cert)
        request = fromstring(zlib.decompress(base64.b64decode(query["SAMLRequest"][0]), -15))
        callback = settings.SITE_URL + "/complete/saml/"
        self.assertEqual(request.attrib["AssertionConsumerServiceURL"], callback)
        request_id = request.attrib["ID"]
        xml = self.saml_response(now, callback, request_id, cert)
        response = self.client.post(
            "/complete/saml/",
            {"SAMLResponse": base64.b64encode(xml).decode(), "RelayState": query["RelayState"][0]},
            secure=True,
        )
        self.confirm_mailbox(response, ConfigScope.SAML)

    def saml_response(self, now: datetime, callback: str, request_id: str, cert: str) -> bytes:
        def instant(seconds: int) -> str:
            return (now + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")

        saml = ElementMaker(namespace=ASSERTION_NS, nsmap={"saml": ASSERTION_NS})
        protocol = ElementMaker(namespace=PROTOCOL_NS, nsmap={"samlp": PROTOCOL_NS, "saml": ASSERTION_NS})
        assertion = saml.Assertion(
            saml.Issuer(ISSUER),
            saml.Subject(
                saml.NameID(self.subject, Format="urn:oasis:names:tc:SAML:2.0:nameid-format:persistent"),
                saml.SubjectConfirmation(
                    saml.SubjectConfirmationData(
                        InResponseTo=request_id, Recipient=callback, NotOnOrAfter=instant(180)
                    ),
                    Method="urn:oasis:names:tc:SAML:2.0:cm:bearer",
                ),
            ),
            saml.Conditions(
                saml.AudienceRestriction(saml.Audience(settings.SITE_URL)),
                NotBefore=instant(-60),
                NotOnOrAfter=instant(180),
            ),
            saml.AuthnStatement(
                saml.AuthnContext(
                    saml.AuthnContextClassRef("urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport")
                ),
                AuthnInstant=instant(0),
                SessionIndex=f"_{uuid4().hex}",
            ),
            saml.AttributeStatement(
                saml.Attribute(saml.AttributeValue(self.address), Name="email"),
                saml.Attribute(saml.AttributeValue(self.subject), Name="name_id"),
            ),
            ID=f"_{uuid4().hex}",
            Version="2.0",
            IssueInstant=instant(0),
        )
        private = self.key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        ).decode()
        signed = OneLogin_Saml2_Utils.add_sign(etree.tostring(assertion), private, cert)
        envelope = protocol.Response(
            saml.Issuer(ISSUER),
            protocol.Status(protocol.StatusCode(Value="urn:oasis:names:tc:SAML:2.0:status:Success")),
            etree.fromstring(signed, parser=etree.XMLParser(resolve_entities=False, no_network=True)),
            ID=f"_{uuid4().hex}",
            Version="2.0",
            IssueInstant=instant(0),
            Destination=callback,
            InResponseTo=request_id,
        )
        return etree.tostring(envelope)

    def test_oidc_sign_in_with_discovery_keys_and_signed_claims(self):
        public_key = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(self.key.public_key()))
        documents = {
            ISSUER + "/.well-known/openid-configuration": {
                "issuer": ISSUER,
                "authorization_endpoint": ISSUER + "/authorize",
                "token_endpoint": ISSUER + "/token",
                "jwks_uri": ISSUER + "/keys",
                "userinfo_endpoint": ISSUER + "/userinfo",
                "id_token_signing_alg_values_supported": ["RS256"],
                "authorization_response_iss_parameter_supported": True,
            },
            ISSUER + "/keys": {"keys": [{**public_key, "alg": "RS256", "kid": "example", "use": "sig"}]},
            ISSUER + "/userinfo": {
                "sub": self.subject,
                "email": self.address,
                "name": "Example Member",
                "email_verified": True,
            },
        }
        endpoints = set()

        def provider(method, url, *args, **kwargs):
            self.assertIn(url, documents)
            endpoints.add(url)
            response = requests.Response()
            response.status_code = 200
            response.url = url
            response.headers["Content-Type"] = "application/json"
            response._content = json.dumps(documents[url]).encode()
            response._content_consumed = True
            return response

        with patch("posthog.api.oidc.pinned_session") as session:
            session.return_value.__enter__.return_value.request.side_effect = provider
            query = self.begin(
                ConfigScope.OIDC,
                oidc_issuer_url=ISSUER,
                oidc_client_id="example",
                oidc_credentials={"client_secret": secrets.token_urlsafe(24)},
            )
            access = secrets.token_urlsafe(24)
            issued = int(time.time())
            claims = {
                "iss": ISSUER,
                "sub": self.subject,
                "aud": "example",
                "iat": issued,
                "exp": issued + 180,
                "auth_time": issued,
                "nonce": query["nonce"][0],
                "at_hash": jwt.utils.base64url_encode(hashlib.sha256(access.encode()).digest()[:16]).decode(),
            }
            documents[ISSUER + "/token"] = {
                "access_token": access,
                "token_type": "Bearer",
                "expires_in": 180,
                "id_token": jwt.encode(claims, self.key, algorithm="RS256", headers={"kid": "example"}),
            }
            response = self.client.get(
                "/complete/oidc/",
                {"state": query["state"][0], "code": secrets.token_urlsafe(24), "iss": ISSUER},
                secure=True,
            )
            self.confirm_mailbox(response, ConfigScope.OIDC)
            self.assertEqual(endpoints, set(documents))

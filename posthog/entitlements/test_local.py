import unittest

from posthog.entitlements.local import local_product_features


class LocalFeaturesTest(unittest.TestCase):
    def test_only_private_oss_deployments_supply_a_local_catalog(self):
        for enabled, cloud, ee in [(False, False, False), (True, True, False), (True, False, True)]:
            self.assertIsNone(local_product_features(enabled=enabled, cloud=cloud, enterprise=ee))

    def test_xaa_is_available_only_when_local_signing_is_configured(self):
        for configured in (False, True):
            with self.subTest(configured=configured):
                features = local_product_features(enabled=True, cloud=False, enterprise=False, xaa=configured)
                assert features is not None
                self.assertEqual("xaa_authentication" in {item["key"] for item in features}, configured)
        self.assertIsNone(local_product_features(enabled=True, cloud=True, enterprise=False, xaa=True))
        self.assertIsNone(local_product_features(enabled=True, cloud=False, enterprise=True, xaa=True))

    def test_local_catalog_has_no_subscription_caps_or_external_service_claims(self):
        features = local_product_features(enabled=True, cloud=False, enterprise=False)
        assert features is not None
        keys = {item["key"] for item in features}
        self.assertEqual(len(keys), len(features))
        self.assertTrue(
            {
                "access_control",
                "role_based_access",
                "property_access_control",
                "approvals",
                "organizations_projects",
                "ip_restrictions",
                "social_sso",
                "automatic_provisioning",
                "sso_enforcement",
                "saml",
                "oidc",
                "scim",
                "member_governance",
                "white_labelling",
                "audit_logs",
                "alerts",
                "group_analytics",
                "logs_retention_30d",
                "session_replay_sampling",
                "replay_recording_duration_minimum",
                "replay_feature_flag_based_recording",
                "subscriptions",
            }
            <= keys
        )
        self.assertFalse(keys & {"hipaa_baa", "managed_reverse_proxy", "posthog_code_usage"})
        self.assertEqual(
            {
                item["key"]: (item["unit"], item["limit"])
                for item in features
                if item["limit"] is not None or item["unit"] is not None
            },
            {"session_replay_data_retention": ("months", 60)},
        )

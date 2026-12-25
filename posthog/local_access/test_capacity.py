from types import SimpleNamespace
from uuid import uuid4

from unittest.mock import AsyncMock, MagicMock, Mock, patch

from django.core.cache import cache
from django.test import SimpleTestCase, override_settings

from posthog.hogql.database.schema.logs import get_hogql_max_bytes_to_read_for_logs_user_queries

from posthog.resource_limits import LimitKey, get_organization_limit

from products.session_replay.backend.presentation.rate_limits import (
    ListingBurstRateThrottle,
    ListingSustainedRateThrottle,
    SnapshotsBurstRateThrottle,
    SnapshotsSustainedRateThrottle,
    get_cached_org_tier,
)
from products.subscriptions.backend.logic.summary_quota import (
    invalidate_summary_quota_cache,
    summary_quota,
    validate_summary_enabled_org_limit,
)
from products.subscriptions.backend.temporal.query_results_summary import condense_query_results


@override_settings(SELF_MANAGED_LOCAL_FEATURES=True, EE_AVAILABLE=False, CLOUD_DEPLOYMENT=None, DEBUG=False)
class LocalCapacityTest(SimpleTestCase):
    def setUp(self):
        super().setUp()
        self.org = Mock(id=uuid4())
        self.org.get_plan_tier.return_value = "free"

    def test_local_summary_count_is_visible_above_the_cloud_limit_and_cannot_inherit_a_stale_cap(self):
        legacy_key = f"subscription:summary_quota:org:{self.org.id}"
        cache.set(legacy_key, {"active_count": 20, "limit": 20, "at_limit": True}, 60)
        self.addCleanup(cache.delete, legacy_key)
        self.addCleanup(invalidate_summary_quota_cache, self.org.id)
        with patch(
            "products.subscriptions.backend.logic.summary_quota.count_active_summaries", return_value=201
        ) as count:
            quota = summary_quota(self.org)
            self.assertEqual(quota.active_count, 201)
            self.assertIsNone(quota.limit)
            self.assertFalse(quota.at_limit)
            validate_summary_enabled_org_limit(self.org, team_id=17, caller_distinct_id="operator", is_create=True)
            self.assertEqual(quota, summary_quota(self.org))
            count.assert_called_once_with(self.org)
        self.assertEqual(get_organization_limit(organization=self.org, key=LimitKey.MAX_DASHBOARDS_PER_TEAM), 5000)
        self.org.get_plan_tier.assert_not_called()

    @override_settings(
        SELF_MANAGED_LOG_QUERY_MAX_BYTES=70_000_000,
        SELF_MANAGED_REPLAY_REQUESTS_PER_MINUTE=25,
        SELF_MANAGED_REPLAY_REQUESTS_PER_HOUR=130,
    )
    def test_scoped_local_capacity_does_not_read_billing_or_cached_plans(self):
        self.assertEqual(get_hogql_max_bytes_to_read_for_logs_user_queries(self.org), 70_000_000)
        self.assertEqual(get_hogql_max_bytes_to_read_for_logs_user_queries(None), 50_000_000_000)
        self.org.get_plan_tier.assert_not_called()
        with patch(
            "products.session_replay.backend.presentation.rate_limits.cache.get", return_value="free"
        ) as get_tier:
            tier = get_cached_org_tier(17)
            get_tier.assert_not_called()
        for cls, count, seconds, scope in [
            (SnapshotsBurstRateThrottle, 25, 60, "snapshots_burst"),
            (ListingBurstRateThrottle, 25, 60, "listing_burst"),
            (SnapshotsSustainedRateThrottle, 130, 3600, "snapshots_sustained"),
            (ListingSustainedRateThrottle, 130, 3600, "listing_sustained"),
        ]:
            with self.subTest(cls=cls):
                throttle = cls()
                for _ in range(2):
                    throttle._apply_tier_rates(tier)
                    self.assertEqual((throttle.num_requests, throttle.duration), (count, seconds))
                    self.assertEqual(throttle.scope, f"{scope}_self_managed")

    def test_disabled_local_access_preserves_plan_limits(self):
        for options in [{"SELF_MANAGED_LOCAL_FEATURES": False}, {"EE_AVAILABLE": True}, {"CLOUD_DEPLOYMENT": "US"}]:
            with self.subTest(options=options), self.settings(**options):
                self.assertEqual(
                    get_organization_limit(organization=self.org, key=LimitKey.MAX_ACTIVE_AI_SUMMARIES_PER_ORG), 20
                )
                self.assertEqual(get_hogql_max_bytes_to_read_for_logs_user_queries(self.org), 50_000_000_000)
                with patch("products.session_replay.backend.presentation.rate_limits.cache.get", return_value="free"):
                    self.assertEqual(get_cached_org_tier(17), "free")

    @override_settings(SELF_MANAGED_AI_MODEL="example-model")
    async def test_condensation_uses_the_configured_model_and_portable_completion_parameters(self):
        client = MagicMock()
        choice = SimpleNamespace(finish_reason="stop", message=SimpleNamespace(content="Two rows."))
        create = AsyncMock(return_value=SimpleNamespace(choices=[choice]))
        client.__aenter__.return_value.chat.completions.create = create
        target = "products.subscriptions.backend.temporal.query_results_summary"
        with (
            patch(f"{target}._get_async_openai_client", return_value=client),
            patch(f"{target}.reserve_ai_call", return_value="example-model") as reserve,
        ):
            result = await condense_query_results(
                "HogQLQuery", {"columns": ["value"], "result": [[1], [2]]}, team=Mock(id=17)
            )
            reserve.assert_called_once_with(17, report=True)
        self.assertEqual(result, "Two rows.")
        create.assert_awaited_once()
        payload = create.await_args.kwargs
        self.assertEqual(payload["model"], "example-model")
        self.assertEqual(payload["max_tokens"], 4096)
        self.assertNotIn("reasoning_effort", payload)
        self.assertNotIn("max_completion_tokens", payload)
        self.assertNotIn("user", payload)

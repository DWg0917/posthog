from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from posthog.tasks import ai_observability_usage_report, usage_report


@override_settings(SELF_MANAGED_LOCAL_FEATURES=True, EE_AVAILABLE=False)
class TestLocalUsagePrivacy(SimpleTestCase):
    def test_queued_reports_do_not_create_reporting_clients(self):
        with (
            patch.object(usage_report, "get_ph_client") as product_client,
            patch.object(ai_observability_usage_report, "get_ph_client") as ai_client,
            patch("posthoganalytics.feature_enabled") as enabled,
        ):
            usage_report.send_all_org_usage_reports.run()
            usage_report.capture_report.run(organization_id="example", full_report_dict={})
            ai_observability_usage_report.send_ai_observability_usage_reports.run()
            ai_observability_usage_report.capture_ai_observability_report.run(organization_id="example", report_dict={})
            product_client.assert_not_called()
            ai_client.assert_not_called()
            enabled.assert_not_called()

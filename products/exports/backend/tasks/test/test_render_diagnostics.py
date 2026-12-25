import traceback

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase, override_settings

from playwright.sync_api import (
    Error as PlaywrightError,
    TimeoutError as PlaywrightTimeoutError,
)

from products.exports.backend.tasks import image_exporter
from products.exports.backend.tasks.failure_handler import BrowserlessUnavailable


@override_settings(BROWSERLESS_CDP_URL="wss://browser.example.com", BROWSERLESS_TOKEN="browser+example")
class RenderDiagnosticsTest(SimpleTestCase):
    def test_navigation_uses_the_full_link_but_diagnostics_omit_its_parameters(self):
        url = "https://example.com/exporter?token=example-link&cache_keys=private-cache"
        for error, expected in (
            (PlaywrightTimeoutError(f'Timeout navigating to "{url}"'), PlaywrightTimeoutError),
            (PlaywrightError(f"Navigation failed at {url}"), PlaywrightError),
            (PlaywrightError(f"WebSocket disconnected at {url} with browser%2Bexample"), BrowserlessUnavailable),
        ):
            playwright = MagicMock()
            browser = playwright.return_value.__enter__.return_value.chromium.connect_over_cdp.return_value
            page = browser.new_context.return_value.new_page.return_value
            page.goto.side_effect = error
            with (
                self.subTest(error=type(error).__name__, expected=expected.__name__),
                patch.object(image_exporter, "sync_playwright", playwright),
                patch.object(image_exporter, "capture_exception") as capture,
                patch.object(image_exporter.posthoganalytics, "tag") as tag,
                self.assertRaises(expected) as caught,
            ):
                image_exporter._screenshot_asset_browserless("test.png", url, 800, ".ExportedInsight")
            self.assertEqual(page.goto.call_args.args[0], url)
            tag.assert_any_call("url_to_render", "/exporter")
            output = (
                "".join(traceback.format_exception(caught.exception))
                + str(capture.call_args_list)
                + str(tag.call_args_list)
            )
            for value in ("example-link", "private-cache", "browser%2Bexample", "browser+example"):
                self.assertNotIn(value, output)
            if expected is PlaywrightTimeoutError:
                self.assertIsInstance(caught.exception.__cause__, PlaywrightTimeoutError)

    def test_viewport_warnings_never_include_access_parameters(self):
        url = "https://example.com/exporter?token=example-link&dataURL=example-content"
        with patch.object(image_exporter.logger, "warning") as warning:
            self.assertEqual(image_exporter._cap_height(1000, 500, url), 500)
            self.assertEqual(image_exporter._cap_height(1000, 500, url, final=True), 500)
            self.assertEqual(image_exporter._resolve_width(8000, 500, url), image_exporter.MAX_WIDTH_PIXELS)
        self.assertEqual([call.kwargs["url"] for call in warning.call_args_list], ["/exporter"] * 3)

    def test_an_unrelated_timeout_keeps_its_original_traceback(self):
        error = PlaywrightTimeoutError("Timeout waiting for a chart")
        self.assertIs(image_exporter._render_error(error), error)

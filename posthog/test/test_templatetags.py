import json
from uuid import UUID

from unittest.mock import patch

from django.template import Context, Template
from django.test import SimpleTestCase

from posthog.templatetags.posthog_filters import compact_number


class TestTemplateTags(SimpleTestCase):
    def test_compact_number(self):
        self.assertEqual(compact_number(5001), "5K")
        self.assertEqual(compact_number(5312), "5.31K")
        self.assertEqual(compact_number(5392), "5.39K")
        self.assertEqual(compact_number(2833102), "2.83M")
        self.assertEqual(compact_number(8283310234), "8.28B")


class TestPageJsonScript(SimpleTestCase):
    def test_compact_context_preserves_text_and_escapes_html(self) -> None:
        value = {"tags": ["a, b: c", "中文", "</script>&"], "nested": {"ok": True}}
        html = Template("{{ value|compact_app_context }}").render(Context({"value": value}))

        assert 'id="posthog-app-context"' in html
        assert html.count("</script>") == 1
        body = html.split(">", 1)[1].rsplit("</script>", 1)[0]
        assert '"nested":{"ok":true}' in body
        assert "<" not in body and ">" not in body and "&" not in body
        assert json.loads(body) == value

    @patch("posthog.templatetags.posthog_filters.capture_exception")
    def test_compact_context_preserves_the_encoder_fallback(self, mock_capture) -> None:
        value = {"bad": {1}, "id": UUID("00000000-0000-4000-8000-000000000001")}
        html = Template("{{ value|compact_app_context }}").render(Context({"value": value}))

        body = html.split(">", 1)[1].rsplit("</script>", 1)[0]
        assert json.loads(body) == {"bad": None, "id": str(value["id"])}
        mock_capture.assert_called_once()

    @patch("posthog.templatetags.posthog_filters.capture_exception")
    def test_unserializable_value_renders_null_and_is_reported(self, mock_capture) -> None:
        uuid = UUID("00000000-0000-4000-8000-000000000001")
        html = Template('{{ value|page_json_script:"x" }}').render(Context({"value": {"bad": {1}, "id": uuid}}))

        body = html.split(">", 1)[1].rsplit("</script>", 1)[0]
        self.assertEqual(json.loads(body), {"bad": None, "id": str(uuid)})
        mock_capture.assert_called_once()
        self.assertIn("set", str(mock_capture.call_args.args[0]))

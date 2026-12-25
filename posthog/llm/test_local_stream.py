import unittest
from unittest.mock import Mock

from posthog.llm.local_stream import LocalTextStream


def packet(content=None, *, reason=None, **fields):
    delta = Mock(content=content, role=None, refusal=None, tool_calls=None, function_call=None)
    delta.configure_mock(**fields)
    return Mock(error=None, choices=[Mock(index=0, delta=delta, finish_reason=reason)])


class TestLocalTextStream(unittest.TestCase):
    def test_reasoning_and_trailing_usage_never_appear_in_the_answer(self):
        answer = LocalTextStream(4)
        self.assertFalse(answer.append(packet(role="assistant", reasoning_content="intermediate")))
        self.assertEqual(answer.text, "")
        self.assertTrue(answer.append(packet("共计")))
        self.assertTrue(answer.append(packet("三", reasoning_content="other intermediate")))
        self.assertEqual(answer.text, "共计三")
        self.assertFalse(answer.append(packet("人", reason="stop")))
        self.assertFalse(answer.append(Mock(error=None, choices=[], usage={"total_tokens": 17})))
        self.assertEqual(answer.finish(), "共计三人")

    def test_only_a_normal_stop_with_nonempty_text_can_complete_a_report(self):
        for partial in (packet("part"), packet("  ", reason="stop"), packet(reason="stop", reasoning_content="text")):
            with self.subTest(partial=partial):
                answer = LocalTextStream(4)
                answer.append(partial)
                with self.assertRaises(ValueError):
                    answer.finish()

    def test_rejects_truncation_unexpected_tools_and_mixed_answers(self):
        choice = packet("b").choices[0]
        for invalid in (
            packet("a", reason="length"),
            packet("", reason="content_filter"),
            packet("a", refusal="blocked"),
            packet("a", tool_calls=[{"name": "example"}]),
            packet("a", function_call={"name": "example"}),
            packet("a", role="user"),
            packet("a\x00b"),
            packet({"text": "a"}),
            Mock(error=None, choices=[choice, choice]),
            Mock(error=None, choices=[Mock(index=1, delta=choice.delta, finish_reason=None)]),
            Mock(error={"code": "failure"}, choices=[]),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                LocalTextStream(10).append(invalid)

    def test_limit_is_cumulative_and_text_after_stop_is_rejected(self):
        answer = LocalTextStream(4)
        answer.append(packet("one"))
        with self.assertRaises(ValueError):
            answer.append(packet("two"))
        self.assertEqual(answer.text, "one")

        answer = LocalTextStream(4)
        answer.append(packet("done", reason="stop"))
        with self.assertRaises(ValueError):
            answer.append(packet("extra"))

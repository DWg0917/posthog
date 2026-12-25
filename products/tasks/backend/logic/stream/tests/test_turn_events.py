import unittest

from products.tasks.backend.logic.stream.turn_events import (
    is_background_turn_complete,
    is_idle_resume_turn_complete,
    is_turn_complete,
    pi_turn_error,
    turn_complete_trace_id,
    turn_completed_successfully,
)


class TurnEventTest(unittest.TestCase):
    def test_completed_turns_have_distinct_outcomes(self):
        for reason, succeeded, failed in [
            ("end_turn", True, False),
            ("cancelled", False, False),
            ("error", False, True),
            (None, False, False),
        ]:
            with self.subTest(reason=reason):
                event = {"type": "pi_event", "event": {"type": "turn_completed", "stopReason": reason}}
                self.assertTrue(is_turn_complete(event))
                self.assertEqual(turn_completed_successfully(event), succeeded)
                self.assertEqual(pi_turn_error(event), failed)

    def test_notification_handling(self):
        for method, reason, complete, background, idle, succeeded in [
            ("_posthog/turn_complete", "idle_resume", True, False, True, False),
            ("_posthog/turn_complete", "end_turn", True, False, False, True),
            ("_posthog/background_turn_complete", "end_turn", False, True, False, False),
            ("session/update", "end_turn", False, False, False, False),
        ]:
            with self.subTest(method=method, reason=reason):
                event = {
                    "type": "notification",
                    "notification": {"method": method, "params": {"stopReason": reason, "traceId": "trace-1"}},
                }
                self.assertEqual(is_turn_complete(event), complete)
                self.assertEqual(is_background_turn_complete(event), background)
                self.assertEqual(is_idle_resume_turn_complete(event), idle)
                self.assertEqual(turn_completed_successfully(event), succeeded)
                self.assertEqual(turn_complete_trace_id(event), "trace-1" if complete or background else None)

    def test_only_matching_prompt_result_completes(self):
        valid = {"type": "notification", "notification": {"result": {"stopReason": "end_turn"}}}
        self.assertTrue(is_turn_complete(valid))
        self.assertTrue(turn_completed_successfully(valid))
        for event in [
            {"type": "notification", "notification": {"result": {"stopReason": "max_tokens"}}},
            {"type": "notification", "notification": {"result": []}},
            {"type": "pi_event", "event": {"type": "tool_call_started", "stopReason": "error"}},
            {"type": "event", "notification": valid["notification"]},
            {"type": "notification", "notification": None},
            {},
        ]:
            with self.subTest(event=event):
                self.assertFalse(is_turn_complete(event))
                self.assertFalse(turn_completed_successfully(event))
                self.assertFalse(pi_turn_error(event))
                self.assertIsNone(turn_complete_trace_id(event))

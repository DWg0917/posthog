import json

import unittest

from posthog.llm.private_chat import chat_request, terminal_events


def frames(chunks):
    return [json.loads(chunk.decode().split("data: ", 1)[1]) for chunk in chunks]


def line(delta, reason=None):
    return "data: " + json.dumps({"choices": [{"delta": delta, "finish_reason": reason}]})


class PrivateChatTest(unittest.TestCase):
    def test_tool_result_is_linked_to_original_call(self):
        payload = chat_request(
            {
                "model": "example",
                "max_tokens": 64,
                "system": [{"type": "text", "text": "Instructions"}],
                "messages": [
                    {
                        "role": "assistant",
                        "content": [{"type": "tool_use", "name": "look", "id": "a", "input": {"id": 3}}],
                    },
                    {
                        "role": "user",
                        "content": [
                            {"type": "tool_result", "tool_use_id": "a", "content": "ok"},
                            {"type": "text", "text": "next"},
                        ],
                    },
                ],
                "tools": [{"name": "look", "input_schema": {"type": "object"}}],
            }
        )
        self.assertEqual([m["role"] for m in payload["messages"]], ["system", "assistant", "tool", "user"])
        self.assertEqual(payload["messages"][2]["tool_call_id"], "a")
        self.assertEqual(payload["tools"][0]["function"]["name"], "look")
        self.assertNotIn("system", payload)

    def test_parallel_calls_are_emitted_separately_after_text(self):
        result = frames(
            terminal_events(
                [
                    ": ping",
                    line({"content": "分"}),
                    line({"content": "析"}),
                    line(
                        {
                            "tool_calls": [
                                {"index": 0, "id": "a", "function": {"name": "first", "arguments": "{"}},
                                {"index": 1, "id": "b", "function": {"name": "second", "arguments": "{}"}},
                            ]
                        }
                    ),
                    line({"tool_calls": [{"index": 0, "function": {"arguments": "}"}}]}, "tool_calls"),
                    "data: [DONE]",
                ],
                "example",
                allowed_tools=frozenset({"first", "second"}),
            )
        )
        self.assertEqual([r["index"] for r in result if r["type"] == "content_block_start"], [0, 1, 2])
        self.assertEqual(
            "".join(r["delta"].get("text", "") for r in result if r["type"] == "content_block_delta"), "分析"
        )
        self.assertEqual(result[-2]["delta"]["stop_reason"], "tool_use")
        self.assertEqual(result[-1]["type"], "message_stop")

    def test_truncated_stream_cannot_finish_or_execute_a_tool(self):
        result = frames(
            terminal_events(
                [line({"tool_calls": [{"index": 0, "id": "a", "function": {"name": "look", "arguments": "{"}}]})],
                "example",
            )
        )
        self.assertEqual(result[-1]["type"], "error")
        self.assertFalse(any(r["type"] in {"content_block_start", "message_stop"} for r in result))

    def test_invalid_tool_sequences_never_reach_the_client(self):
        call = {"index": 0, "id": "x", "function": {"name": "first", "arguments": "{}"}}
        for calls in (
            [call, {**call, "index": 1}],
            [{**call, "index": 2}],
            [{**call, "function": {"name": "unknown", "arguments": "{}"}}],
        ):
            with self.subTest(calls=calls):
                chunks = [line({"tool_calls": calls}, "tool_calls"), "data: [DONE]"]
                result = frames(terminal_events(chunks, "example", allowed_tools=frozenset({"first"})))
                self.assertEqual([event["type"] for event in result], ["message_start", "error"])

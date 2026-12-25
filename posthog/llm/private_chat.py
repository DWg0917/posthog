import json
from collections.abc import Iterable, Iterator
from typing import Any
from uuid import uuid4


def _text(value: object) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, list) and all(
        isinstance(b, dict) and b.get("type") == "text" and isinstance(b.get("text"), str) for b in value
    ):
        return "\n".join(b["text"] for b in value)
    raise ValueError("Expected text blocks")


def chat_request(request: dict[str, Any]) -> dict[str, Any]:
    messages: list[dict[str, Any]] = []
    if request.get("system"):
        messages.append({"role": "system", "content": _text(request["system"])})
    for message in request["messages"]:
        role, content = message["role"], message["content"]
        if isinstance(content, str):
            messages.append({"role": role, "content": content})
            continue
        parts = []
        calls = []
        for block in content:
            match block["type"]:
                case "text":
                    parts.append(_text(block["text"]))
                case "tool_use" if role == "assistant":
                    calls.append(
                        {
                            "type": "function",
                            "id": block["id"],
                            "function": {"name": block["name"], "arguments": json.dumps(block["input"])},
                        }
                    )
                case "tool_result" if role == "user":
                    text = _text(block.get("content", ""))
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": block["tool_use_id"],
                            "content": ("Error: " if block.get("is_error") else "") + text,
                        }
                    )
                case _:
                    raise ValueError("Unsupported content block")
        if parts or calls:
            item: dict[str, Any] = {"role": role, "content": "\n".join(parts)}
            if calls:
                item["tool_calls"] = calls
            messages.append(item)
    body = {key: request[key] for key in ("model", "temperature", "max_tokens") if key in request}
    body.update(messages=messages, stream=True)
    if request.get("tools"):
        body["tools"] = [
            {
                "type": "function",
                "function": {
                    "name": t["name"],
                    "description": t.get("description", ""),
                    "parameters": t["input_schema"],
                },
            }
            for t in request["tools"]
        ]
    return body


def _event(kind: str, **data: object) -> bytes:
    payload = json.dumps({"type": kind, **data}, ensure_ascii=False)
    return f"event: {kind}\ndata: {payload}\n\n".encode()


def terminal_events(
    lines: Iterable[str], model: str, *, allowed_tools: frozenset[str] = frozenset()
) -> Iterator[bytes]:
    yield _event(
        "message_start",
        message={
            "id": "msg_" + uuid4().hex,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [],
            "stop_reason": None,
            "stop_sequence": None,
            "usage": {"input_tokens": 0, "output_tokens": 0},
        },
    )
    text_open = False
    calls: dict[int, dict[str, str]] = {}
    size = 0
    reason = None
    output_tokens = 0
    try:
        for line in lines:
            if not line.startswith("data:"):
                continue
            raw = line[5:].strip()
            if raw == "[DONE]":
                break
            packet = json.loads(raw)
            if "error" in packet:
                raise ValueError
            if packet.get("usage"):
                output_tokens = int(packet["usage"].get("completion_tokens", 0))
            if not packet.get("choices"):
                continue
            if reason is not None or len(packet["choices"]) != 1:
                raise ValueError
            choice = packet["choices"][0]
            delta = choice.get("delta") or {}
            if text := delta.get("content"):
                if not isinstance(text, str):
                    raise ValueError
                if not text_open:
                    yield _event("content_block_start", index=0, content_block={"type": "text", "text": ""})
                    text_open = True
                yield _event("content_block_delta", index=0, delta={"type": "text_delta", "text": text})
            for part in delta.get("tool_calls") or []:
                index = part["index"]
                if type(index) is not int or not 0 <= index < 100:
                    raise ValueError
                call = calls.setdefault(index, {"id": "", "name": "", "arguments": ""})
                fn = part.get("function") or {}
                for key, value in (
                    ("id", part.get("id")),
                    ("name", fn.get("name")),
                    ("arguments", fn.get("arguments")),
                ):
                    if value:
                        size += len(value.encode("utf-8"))
                        if size > 1048576:
                            raise ValueError
                        call[key] += value
            reason = choice.get("finish_reason") or reason
        if reason not in ("stop", "length", "tool_calls") or bool(calls) != (reason == "tool_calls"):
            raise ValueError
        if set(calls) != set(range(len(calls))) or len({call["id"] for call in calls.values()}) != len(calls):
            raise ValueError
        for call in calls.values():
            if (
                not call["id"]
                or call["name"] not in allowed_tools
                or not isinstance(json.loads(call["arguments"]), dict)
            ):
                raise ValueError
    except (ValueError, TypeError, AttributeError, KeyError, IndexError, RecursionError, OverflowError):
        yield _event(
            "error",
            error={"type": "api_error", "message": "The model returned an incomplete response. Retry the request."},
        )
        return
    if text_open:
        yield _event("content_block_stop", index=0)
    for index, key in enumerate(sorted(calls), int(text_open)):
        call = calls[key]
        yield _event(
            "content_block_start",
            index=index,
            content_block={"type": "tool_use", "id": call["id"], "name": call["name"], "input": {}},
        )
        yield _event(
            "content_block_delta", index=index, delta={"type": "input_json_delta", "partial_json": call["arguments"]}
        )
        yield _event("content_block_stop", index=index)
    yield _event(
        "message_delta",
        delta={
            "stop_reason": {"stop": "end_turn", "length": "max_tokens", "tool_calls": "tool_use"}[reason],
            "stop_sequence": None,
        },
        usage={"output_tokens": output_tokens},
    )
    yield _event("message_stop")

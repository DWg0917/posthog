from typing import Any

TURN_COMPLETE_METHOD = "_posthog/turn_complete"
BACKGROUND_TURN_COMPLETE_METHOD = "_posthog/background_turn_complete"
STOP_REASON_END_TURN = "end_turn"
PI_RUNTIME_ERROR_MESSAGE = "The agent stopped because of a runtime error."


def _notification(event: dict[str, Any]) -> dict[str, Any]:
    body = event.get("notification")
    return body if event.get("type") == "notification" and isinstance(body, dict) else {}


def _pi_completion(event: dict[str, Any]) -> dict[str, Any] | None:
    body = event.get("event")
    if event.get("type") == "pi_event" and isinstance(body, dict) and body.get("type") == "turn_completed":
        return body
    return None


def _notification_payload(event: dict[str, Any]) -> dict[str, Any]:
    body = _notification(event)
    key = "params" if body.get("method") in (TURN_COMPLETE_METHOD, BACKGROUND_TURN_COMPLETE_METHOD) else "result"
    data = body.get(key)
    return data if isinstance(data, dict) else {}


def is_turn_complete(event: dict[str, Any]) -> bool:
    body = _notification(event)
    if body.get("method") == TURN_COMPLETE_METHOD or _pi_completion(event) is not None:
        return True
    result = body.get("result")
    return isinstance(result, dict) and result.get("stopReason") == STOP_REASON_END_TURN


def is_background_turn_complete(event: dict[str, Any]) -> bool:
    return _notification(event).get("method") == BACKGROUND_TURN_COMPLETE_METHOD


def is_idle_resume_turn_complete(event: dict[str, Any]) -> bool:
    return (
        _notification(event).get("method") == TURN_COMPLETE_METHOD
        and _notification_payload(event).get("stopReason") == "idle_resume"
    )


def turn_completed_successfully(event: dict[str, Any]) -> bool:
    if not is_turn_complete(event):
        return False
    payload = _pi_completion(event) or _notification_payload(event)
    return payload.get("stopReason") == STOP_REASON_END_TURN


def pi_turn_error(event: dict[str, Any]) -> bool:
    body = _pi_completion(event)
    return body is not None and body.get("stopReason") == "error"


def turn_complete_trace_id(event: dict[str, Any]) -> str | None:
    if not (is_turn_complete(event) or is_background_turn_complete(event)):
        return None
    payload = _pi_completion(event) or _notification_payload(event)
    trace_id = payload.get("traceId")
    return trace_id if isinstance(trace_id, str) and trace_id else None

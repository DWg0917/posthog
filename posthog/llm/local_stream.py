from __future__ import annotations

from io import StringIO
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from openai.types.chat import ChatCompletionChunk


class LocalTextStream:
    def __init__(self, max_characters: int) -> None:
        self._limit = max_characters
        self._text = StringIO()
        self._stopped = False

    def append(self, packet: ChatCompletionChunk) -> bool:
        """Return whether this chunk adds text for an interim chat update."""
        if getattr(packet, "error", None) is not None:
            raise ValueError("Model stream error.")
        if packet.choices == []:
            return False
        if self._stopped or not packet.choices or len(packet.choices) != 1:
            raise ValueError("Expected a single response.")
        choice = packet.choices[0]
        delta = choice.delta
        if (
            choice.index != 0
            or choice.finish_reason not in (None, "stop")
            or delta is None
            or delta.tool_calls
            or delta.function_call
            or delta.refusal
            or delta.role not in (None, "assistant")
        ):
            raise ValueError("Unsupported model response.")
        self._stopped = choice.finish_reason == "stop"
        fragment = delta.content
        if fragment is None or fragment == "":
            return False
        if not isinstance(fragment, str) or "\x00" in fragment or self._text.tell() + len(fragment) > self._limit:
            raise ValueError("Invalid response text.")
        self._text.write(fragment)
        return not self._stopped

    @property
    def text(self) -> str:
        return self._text.getvalue()

    def finish(self) -> str:
        text = self.text
        if not self._stopped or not text.strip():
            raise ValueError("Incomplete model response.")
        return text

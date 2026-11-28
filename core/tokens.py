"""Cheap token estimation.

Real tokenizers differ per model, so the gateway uses a rough rule of thumb
(about 4 characters per token). It is only used when a provider does not report
usage, and later for quota reservations that get reconciled with real numbers.
"""

from typing import Any

CHARS_PER_TOKEN = 4


def estimate_text_tokens(text: str) -> int:
    if not text:
        return 0
    return max(1, len(text) // CHARS_PER_TOKEN)


def _content_text(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):  # multi-part content: [{"type": "text", "text": "..."}]
        return " ".join(str(part.get("text", "")) for part in content if isinstance(part, dict))
    return str(content)


def estimate_prompt_tokens(messages: list[dict[str, Any]]) -> int:
    text = " ".join(_content_text(m.get("content")) for m in messages)
    return estimate_text_tokens(text)


def completion_usage(data: dict[str, Any], messages: list[dict[str, Any]]) -> tuple[int, int]:
    """(prompt, completion) from a completion body, estimated if usage is missing."""
    usage = data.get("usage") or {}
    prompt = usage.get("prompt_tokens")
    if prompt is None:
        prompt = estimate_prompt_tokens(messages)
    completion = usage.get("completion_tokens")
    if completion is None:
        choices = data.get("choices") or [{}]
        text = str((choices[0].get("message") or {}).get("content") or "")
        completion = estimate_text_tokens(text)
    return int(prompt), int(completion)

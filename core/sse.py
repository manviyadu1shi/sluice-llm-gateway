"""Helpers for OpenAI-style Server-Sent Events (SSE) streams.

A streamed chat completion is a series of lines like `data: {json}` separated by
blank lines and ending with `data: [DONE]`. The gateway relays those lines to the
client unchanged and peeks at them to find the token usage for the ledger.
"""

import json
from typing import Any

DONE = "[DONE]"


def parse_data_line(line: str) -> dict[str, Any] | None:
    """Return the JSON payload of a `data:` line, or None for anything else."""
    if not line.startswith("data:"):
        return None
    payload = line[len("data:") :].strip()
    if not payload or payload == DONE:
        return None
    try:
        data = json.loads(payload)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def usage_from_chunk(chunk: dict[str, Any]) -> dict[str, Any] | None:
    usage = chunk.get("usage")
    return usage if isinstance(usage, dict) else None


def content_from_chunk(chunk: dict[str, Any]) -> str:
    """Concatenate the text deltas in a chunk (used to estimate tokens if usage is missing)."""
    parts = []
    for choice in chunk.get("choices") or []:
        delta = choice.get("delta") or {}
        if isinstance(delta.get("content"), str):
            parts.append(delta["content"])
    return "".join(parts)


def format_event(data: dict[str, Any] | str) -> str:
    body = data if isinstance(data, str) else json.dumps(data)
    return f"data: {body}\n\n"

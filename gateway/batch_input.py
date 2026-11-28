"""Parse and validate an uploaded JSONL batch file.

Each non-empty line is a JSON object:
    {"custom_id": "q1", "messages": [...], "model": "mock-b", "max_tokens": 50}
`custom_id` must be unique within the file; `model` is optional (the job's
default model is used); other fields (max_tokens, temperature, ...) pass through
to the provider. The whole file is rejected on the first bad line, with its line
number, so a job never starts half-valid.
"""

import json
from typing import Any

from pydantic import ValidationError

from core.models_config import ModelConfig
from gateway.schemas import ChatMessage

MAX_LINES = 10_000
MAX_CUSTOM_ID_LEN = 200
NOT_PASSED_THROUGH = {"custom_id", "model", "stream", "stream_options"}


class BatchInputError(ValueError):
    pass


def default_model(models: dict[str, ModelConfig]) -> str:
    """The model with the best (lowest) priority number in config/models.yaml."""
    return min(models.values(), key=lambda m: m.priority).name


def parse_jsonl(text: str, models: dict[str, ModelConfig], job_model: str) -> list[dict[str, Any]]:
    """Return items shaped {line, custom_id, model, body} or raise BatchInputError."""
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for number, raw in enumerate(text.splitlines(), start=1):
        if not raw.strip():
            continue
        if len(items) >= MAX_LINES:
            raise BatchInputError(f"too many lines (max {MAX_LINES})")
        try:
            obj = json.loads(raw)
        except ValueError as exc:
            raise BatchInputError(f"line {number}: invalid JSON ({exc.msg})") from None
        if not isinstance(obj, dict):
            raise BatchInputError(f"line {number}: expected a JSON object")

        custom_id = obj.get("custom_id")
        if not isinstance(custom_id, str) or not custom_id.strip():
            raise BatchInputError(f"line {number}: custom_id must be a non-empty string")
        if len(custom_id) > MAX_CUSTOM_ID_LEN:
            raise BatchInputError(f"line {number}: custom_id is too long")
        if custom_id in seen:
            raise BatchInputError(f"line {number}: duplicate custom_id {custom_id!r}")
        seen.add(custom_id)

        model = obj.get("model") or job_model
        if model not in models:
            raise BatchInputError(f"line {number}: unknown model {model!r}")

        messages = obj.get("messages")
        if not isinstance(messages, list) or not messages:
            raise BatchInputError(f"line {number}: messages must be a non-empty list")
        try:
            for m in messages:
                ChatMessage.model_validate(m)
        except ValidationError:
            raise BatchInputError(f"line {number}: each message needs a role") from None

        body = {k: v for k, v in obj.items() if k not in NOT_PASSED_THROUGH}
        items.append({"line": number, "custom_id": custom_id, "model": model, "body": body})

    if not items:
        raise BatchInputError("the file contains no lines")
    return items

"""JSONL batch file validation."""

import json
from pathlib import Path

import pytest

from core.models_config import load_models
from gateway.batch_input import BatchInputError, default_model, parse_jsonl

MODELS = load_models(Path(__file__).resolve().parents[2] / "config" / "models.yaml")


def line(**obj: object) -> str:
    base = {"custom_id": "a", "messages": [{"role": "user", "content": "hi"}]}
    base.update(obj)
    return json.dumps(base)


def test_default_model_is_highest_priority() -> None:
    assert default_model(MODELS) == "mock-a"


def test_parses_lines_and_applies_default_model() -> None:
    text = "\n".join([line(custom_id="a"), "", line(custom_id="b", model="mock-b", max_tokens=9)])
    items = parse_jsonl(text, MODELS, "mock-a")
    assert [(i["line"], i["custom_id"], i["model"]) for i in items] == [
        (1, "a", "mock-a"),
        (3, "b", "mock-b"),
    ]
    assert items[1]["body"] == {"messages": [{"role": "user", "content": "hi"}], "max_tokens": 9}


def test_stream_fields_are_dropped() -> None:
    items = parse_jsonl(line(stream=True, stream_options={}), MODELS, "mock-a")
    assert "stream" not in items[0]["body"] and "stream_options" not in items[0]["body"]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("not json", "line 1: invalid JSON"),
        ("[1, 2]", "line 1: expected a JSON object"),
        (line(custom_id=""), "custom_id must be a non-empty string"),
        (line() + "\n" + line(), "line 2: duplicate custom_id"),
        (line(model="gpt-nope"), "unknown model"),
        (line(messages=[]), "messages must be a non-empty list"),
        (line(messages=[{"content": "no role"}]), "each message needs a role"),
        ("\n\n", "no lines"),
    ],
)
def test_bad_files_are_rejected_with_line_number(text: str, message: str) -> None:
    with pytest.raises(BatchInputError, match=message):
        parse_jsonl(text, MODELS, "mock-a")

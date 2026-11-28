"""SSE parsing helpers and the token estimator."""

from core.sse import content_from_chunk, format_event, parse_data_line, usage_from_chunk
from core.tokens import estimate_prompt_tokens, estimate_text_tokens
from gateway.schemas import ChatRequest, build_upstream_payload


def test_parse_data_line() -> None:
    assert parse_data_line('data: {"a": 1}') == {"a": 1}
    assert parse_data_line("data: [DONE]") is None
    assert parse_data_line("") is None
    assert parse_data_line(": keep-alive") is None
    assert parse_data_line("data: not json") is None


def test_usage_and_content_extraction() -> None:
    chunk = {"choices": [{"delta": {"content": "hi"}}], "usage": {"prompt_tokens": 3}}
    assert content_from_chunk(chunk) == "hi"
    assert usage_from_chunk(chunk) == {"prompt_tokens": 3}
    assert usage_from_chunk({"choices": []}) is None
    assert content_from_chunk({"choices": [{"delta": {}}]}) == ""


def test_format_event_round_trip() -> None:
    line = format_event({"x": 1})
    assert line.endswith("\n\n")
    assert parse_data_line(line.strip()) == {"x": 1}


def test_token_estimates() -> None:
    assert estimate_text_tokens("") == 0
    assert estimate_text_tokens("abc") == 1
    assert estimate_text_tokens("a" * 400) == 100
    messages = [
        {"role": "system", "content": "a" * 40},
        {"role": "user", "content": [{"type": "text", "text": "b" * 40}]},
    ]
    assert estimate_prompt_tokens(messages) == 20  # 81 chars incl. joining space


def test_upstream_payload_requests_usage_and_passes_extras() -> None:
    body = ChatRequest(
        model="ollama", messages=[{"role": "user", "content": "hi"}], stream=True, top_p=0.5
    )
    payload = build_upstream_payload(body)
    assert payload["stream_options"] == {"include_usage": True}
    assert payload["top_p"] == 0.5  # unknown fields pass through
    assert "temperature" not in payload  # unset fields are not sent

    payload = build_upstream_payload(body.model_copy(update={"stream": False}))
    assert "stream_options" not in payload

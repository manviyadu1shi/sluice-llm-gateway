"""The mock provider answers in OpenAI shape and obeys its behavior switches."""

from collections.abc import AsyncIterator

import httpx
import pytest

from core.sse import parse_data_line
from mock_provider.app import Behavior, app

CHAT = {"model": "mock-a", "messages": [{"role": "user", "content": "hello there"}]}


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    app.state.behavior = Behavior()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://mock") as c:
        yield c
    app.state.behavior = Behavior()


async def test_non_streaming_reply_has_usage(client: httpx.AsyncClient) -> None:
    resp = await client.post("/v1/chat/completions", json=CHAT)
    assert resp.status_code == 200
    data = resp.json()
    assert "hello there" in data["choices"][0]["message"]["content"]
    assert data["usage"]["prompt_tokens"] > 0
    assert data["usage"]["completion_tokens"] > 0


async def test_streaming_reply_ends_with_usage_and_done(client: httpx.AsyncClient) -> None:
    body = {**CHAT, "stream": True, "stream_options": {"include_usage": True}}
    resp = await client.post("/v1/chat/completions", json=body)
    assert resp.status_code == 200
    lines = [line for line in resp.text.split("\n") if line]
    assert lines[-1] == "data: [DONE]"
    chunks = [parse_data_line(line) for line in lines[:-1]]
    text = "".join(c["choices"][0]["delta"].get("content", "") for c in chunks if c["choices"])
    assert "hello there" in text
    assert chunks[-1]["usage"]["completion_tokens"] > 0


async def test_streaming_without_usage_option_has_no_usage_chunk(
    client: httpx.AsyncClient,
) -> None:
    resp = await client.post("/v1/chat/completions", json={**CHAT, "stream": True})
    assert "usage" not in resp.text


@pytest.mark.parametrize(
    ("behavior", "status"),
    [({"down": True}, 503), ({"error_rate": 1.0}, 500), ({"rate_limit_rate": 1.0}, 429)],
)
async def test_failure_switches(client: httpx.AsyncClient, behavior: dict, status: int) -> None:
    assert (await client.post("/admin/behavior", json=behavior)).status_code == 200
    resp = await client.post("/v1/chat/completions", json=CHAT)
    assert resp.status_code == status


async def test_empty_post_resets_behavior(client: httpx.AsyncClient) -> None:
    await client.post("/admin/behavior", json={"down": True})
    await client.post("/admin/behavior", json={})
    assert (await client.get("/admin/behavior")).json()["down"] is False
    assert (await client.post("/v1/chat/completions", json=CHAT)).status_code == 200


async def test_invalid_behavior_is_rejected(client: httpx.AsyncClient) -> None:
    resp = await client.post("/admin/behavior", json={"error_rate": 2})
    assert resp.status_code == 422


async def test_stats_count_requests_by_status(client: httpx.AsyncClient) -> None:
    await client.post("/admin/stats/reset")
    await client.post("/v1/chat/completions", json=CHAT)
    await client.post("/admin/behavior", json={"rate_limit_rate": 1.0})
    await client.post("/v1/chat/completions", json=CHAT)
    await client.post("/v1/chat/completions", json=CHAT)
    assert (await client.get("/admin/stats")).json() == {
        "requests": 3,
        "by_status": {"200": 1, "429": 2},
    }

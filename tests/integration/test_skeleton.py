"""End-to-end checks for the skeleton: auth, chat (plain and streamed), ledger rows."""

import json

import asyncpg
import httpx
import pytest

from tests.integration.conftest import ADMIN_KEY, TeamKey, wait_for_event

MESSAGES = [{"role": "user", "content": "Say hello in five words."}]


def auth(team_key: TeamKey) -> dict[str, str]:
    return {"Authorization": f"Bearer {team_key.key}"}


async def test_healthz(gateway: httpx.AsyncClient) -> None:
    resp = await gateway.get("/healthz")
    assert resp.json() == {"status": "ok", "postgres": "ok", "redis": "ok"}


async def test_admin_endpoints_require_admin_key(gateway: httpx.AsyncClient) -> None:
    body = {"name": "x", "tokens_per_minute": 1, "monthly_token_budget": 1}
    assert (await gateway.post("/admin/teams", json=body)).status_code == 401
    bad = {"X-Admin-Key": "wrong"}
    assert (await gateway.post("/admin/teams", json=body, headers=bad)).status_code == 401


async def test_key_for_unknown_team_is_404(gateway: httpx.AsyncClient) -> None:
    admin = {"X-Admin-Key": ADMIN_KEY}
    resp = await gateway.post("/admin/keys", headers=admin, json={"team_id": "not-a-uuid"})
    assert resp.status_code == 404


async def test_only_key_hash_is_stored(team_key: TeamKey, db: asyncpg.Connection) -> None:
    row = await db.fetchrow("SELECT * FROM api_keys WHERE id = $1::uuid", team_key.key_id)
    assert team_key.key not in json.dumps(dict(row), default=str)
    assert team_key.key.startswith(row["key_prefix"])


async def test_chat_rejects_missing_and_bad_keys(gateway: httpx.AsyncClient) -> None:
    body = {"model": "mock-a", "messages": MESSAGES}
    assert (await gateway.post("/v1/chat/completions", json=body)).status_code == 401
    bad = {"Authorization": "Bearer gw_doesnotexist"}
    assert (await gateway.post("/v1/chat/completions", json=body, headers=bad)).status_code == 401


async def test_models_lists_config(gateway: httpx.AsyncClient, team_key: TeamKey) -> None:
    resp = await gateway.get("/v1/models", headers=auth(team_key))
    assert {"mock-a", "mock-b", "ollama"} <= {m["id"] for m in resp.json()["data"]}


async def test_non_streamed_chat_is_recorded(
    gateway: httpx.AsyncClient, team_key: TeamKey, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    body = {"model": "mock-a", "messages": MESSAGES}
    resp = await gateway.post("/v1/chat/completions", json=body, headers=auth(team_key))
    assert resp.status_code == 200, resp.text
    assert resp.headers["X-Provider"] == "mock-a"
    assert resp.headers["X-Cache"] == "BYPASS"  # no temperature 0, so not cacheable
    usage = resp.json()["usage"]

    row = await wait_for_event(db, resp.headers["X-Request-Id"])
    assert str(row["team_id"]) == team_key.team_id
    assert str(row["key_id"]) == team_key.key_id
    assert (row["model"], row["provider"], row["status"]) == ("mock-a", "mock-a", "ok")
    assert row["prompt_tokens"] == usage["prompt_tokens"]
    assert row["completion_tokens"] == usage["completion_tokens"]
    assert row["cost_usd"] > 0
    assert row["cache_hit"] is False


async def test_streamed_chat_is_recorded(
    gateway: httpx.AsyncClient, team_key: TeamKey, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    body = {"model": "mock-b", "messages": MESSAGES, "stream": True}
    async with gateway.stream(
        "POST", "/v1/chat/completions", json=body, headers=auth(team_key)
    ) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/event-stream")
        assert resp.headers["X-Provider"] == "mock-b"
        request_id = resp.headers["X-Request-Id"]
        lines = [line async for line in resp.aiter_lines() if line]

    assert lines[-1] == "data: [DONE]"
    chunks = [json.loads(line.removeprefix("data: ")) for line in lines[:-1]]
    text = "".join(c["choices"][0]["delta"].get("content", "") for c in chunks if c["choices"])
    assert "Say hello in five words." in text
    usage = chunks[-1]["usage"]

    row = await wait_for_event(db, request_id)
    assert (row["model"], row["status"]) == ("mock-b", "ok")
    assert row["prompt_tokens"] == usage["prompt_tokens"]
    assert row["completion_tokens"] == usage["completion_tokens"]


async def test_unknown_model_is_404(gateway: httpx.AsyncClient, team_key: TeamKey) -> None:
    body = {"model": "gpt-nope", "messages": MESSAGES}
    resp = await gateway.post("/v1/chat/completions", json=body, headers=auth(team_key))
    assert resp.status_code == 404


@pytest.mark.parametrize("stream", [False, True])
async def test_real_ollama_on_host(
    gateway: httpx.AsyncClient, team_key: TeamKey, db: asyncpg.Connection, stream: bool
) -> None:
    body = {"model": "ollama", "messages": MESSAGES, "max_tokens": 20, "stream": stream}
    async with gateway.stream(
        "POST", "/v1/chat/completions", json=body, headers=auth(team_key)
    ) as resp:
        raw = (await resp.aread()).decode()
    assert resp.status_code == 200, raw
    assert resp.headers["X-Provider"] == "ollama"
    row = await wait_for_event(db, resp.headers["X-Request-Id"])
    assert (row["provider"], row["status"]) == ("ollama", "ok")
    assert row["prompt_tokens"] > 0 and row["completion_tokens"] > 0
    assert row["cost_usd"] == 0

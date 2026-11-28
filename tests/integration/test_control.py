"""Block 2 checks against the running stack (2 gateway replicas, real Redis).

1. mock-a down -> traffic moves to the backup with no client errors
2. an over-quota team gets 429 with Retry-After
3. a repeated temperature-0 prompt is a cache HIT, and never across teams
4. 200 concurrent requests across 2 replicas never exceed the team's limit
"""

import asyncio
import time

import asyncpg
import httpx

from tests.integration.conftest import (
    ADMIN_KEY,
    GATEWAY_URLS,
    TeamKey,
    create_team_key,
    wait_for_event,
)


def auth(team_key: TeamKey) -> dict[str, str]:
    return {"Authorization": f"Bearer {team_key.key}"}


def chat(model: str = "mock-a", content: str = "hello", **extra: object) -> dict:
    return {"model": model, "messages": [{"role": "user", "content": content}], **extra}


# 1. failover ---------------------------------------------------------------


async def test_mock_a_down_moves_traffic_to_backup_without_client_errors(
    team_key: TeamKey, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    await mock_a.post("/admin/behavior", json={"down": True})

    async def one(client: httpx.AsyncClient, i: int) -> httpx.Response:
        return await client.post(
            "/v1/chat/completions", json=chat(content=f"msg {i}"), headers=auth(team_key)
        )

    clients = [httpx.AsyncClient(base_url=url, timeout=30) for url in GATEWAY_URLS]
    try:
        responses = await asyncio.gather(*(one(clients[i % 2], i) for i in range(20)))
        assert [r.status_code for r in responses] == [200] * 20
        assert {r.headers["X-Provider"] for r in responses} == {"mock-b"}
        assert all("[mock-b]" in r.json()["choices"][0]["message"]["content"] for r in responses)

        row = await wait_for_event(db, responses[-1].headers["X-Request-Id"])
        assert (row["model"], row["provider"], row["status"]) == ("mock-a", "mock-b", "ok")

        # Each replica's mock-a breaker has opened, so mock-a is now skipped instantly.
        for client in clients:
            state = await client.get("/admin/providers", headers={"X-Admin-Key": ADMIN_KEY})
            assert state.json()["breakers"]["mock-a"]["state"] == "open"
    finally:
        for client in clients:
            await client.aclose()


async def test_streaming_fails_over_before_first_token(
    gateway: httpx.AsyncClient, team_key: TeamKey, mock_a: httpx.AsyncClient
) -> None:
    await mock_a.post("/admin/behavior", json={"down": True})
    body = chat(content="stream me", stream=True)
    async with gateway.stream(
        "POST", "/v1/chat/completions", json=body, headers=auth(team_key)
    ) as resp:
        text = (await resp.aread()).decode()
    assert resp.status_code == 200
    assert resp.headers["X-Provider"] == "mock-b"
    assert "[mock-b]" in text and text.rstrip().endswith("data: [DONE]")


async def test_provider_429_triggers_failover(
    gateway: httpx.AsyncClient, team_key: TeamKey, mock_a: httpx.AsyncClient
) -> None:
    await mock_a.post("/admin/behavior", json={"rate_limit_rate": 1.0})
    resp = await gateway.post("/v1/chat/completions", json=chat(), headers=auth(team_key))
    assert resp.status_code == 200
    assert resp.headers["X-Provider"] == "mock-b"


# 2. quota ------------------------------------------------------------------


async def test_over_quota_team_gets_429_with_retry_after(
    gateway: httpx.AsyncClient, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    # Each request reserves about 201 of the team's 300 tokens per minute. Slow the
    # provider down so three requests are in flight at once: only one reservation
    # fits. (One at a time they would all pass, because each refunds its unused part.)
    await mock_a.post("/admin/behavior", json={"latency_ms": 500})
    team = await create_team_key(gateway, tokens_per_minute=300)
    body = chat(max_tokens=200)
    responses = await asyncio.gather(
        *(gateway.post("/v1/chat/completions", json=body, headers=auth(team)) for _ in range(3))
    )
    assert sorted(r.status_code for r in responses) == [200, 429, 429]
    rejected = next(r for r in responses if r.status_code == 429)
    assert int(rejected.headers["Retry-After"]) >= 1
    assert rejected.json()["error"]["type"] == "rate_limit_exceeded"
    row = await wait_for_event(db, rejected.headers["X-Request-Id"])
    assert (row["status"], row["prompt_tokens"]) == ("rate_limited", 0)


async def test_request_larger_than_the_whole_bucket_is_refused(gateway: httpx.AsyncClient) -> None:
    team = await create_team_key(gateway, tokens_per_minute=100)
    resp = await gateway.post("/v1/chat/completions", json=chat(max_tokens=500), headers=auth(team))
    assert resp.status_code == 429
    assert resp.json()["error"]["type"] == "request_too_large"


# 3. cache ------------------------------------------------------------------


async def test_repeated_temperature_zero_prompt_hits_cache_per_team_only(
    gateway: httpx.AsyncClient, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    team1 = await create_team_key(gateway)
    team2 = await create_team_key(gateway)
    body = chat(content=f"cache me {time.time()}", temperature=0)

    first = await gateway.post("/v1/chat/completions", json=body, headers=auth(team1))
    second = await gateway.post("/v1/chat/completions", json=body, headers=auth(team1))
    other = await gateway.post("/v1/chat/completions", json=body, headers=auth(team2))

    assert (first.headers["X-Cache"], first.headers["X-Provider"]) == ("MISS", "mock-a")
    assert (second.headers["X-Cache"], second.headers["X-Provider"]) == ("HIT", "cache")
    assert second.json() == first.json()
    assert other.headers["X-Cache"] == "MISS"  # same prompt, different team
    assert other.json()["id"] != first.json()["id"]

    row = await wait_for_event(db, second.headers["X-Request-Id"])
    assert (row["cache_hit"], row["provider"], row["cost_usd"]) == (True, "cache", 0)


async def test_non_zero_temperature_and_streams_bypass_cache(
    gateway: httpx.AsyncClient, team_key: TeamKey, mock_a: httpx.AsyncClient
) -> None:
    for body in (chat(temperature=0.7), chat(temperature=0, stream=True)):
        for _ in range(2):
            resp = await gateway.post("/v1/chat/completions", json=body, headers=auth(team_key))
            assert resp.headers["X-Cache"] == "BYPASS"


# 4. limiter across 2 replicas -----------------------------------------------


async def test_limiter_holds_across_two_replicas_under_200_concurrent_requests(
    db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    limits = httpx.Limits(max_connections=300, max_keepalive_connections=300)
    clients = [httpx.AsyncClient(base_url=u, timeout=60, limits=limits) for u in GATEWAY_URLS]
    try:
        instances = {(await c.get("/healthz")).headers["X-Gateway-Instance"] for c in clients}
        assert len(instances) == 2, "expected two distinct gateway replicas"

        # Each request reserves 11 tokens and really uses about 5. With 200 ms of
        # provider latency all 200 reservations are held at once (200 x 11 = 2200),
        # far more than the bucket, so the limit is genuinely tested.
        await mock_a.post("/admin/behavior", json={"latency_ms": 200})
        capacity = 600  # tokens per minute, refills at 10 tokens per second
        team = await create_team_key(clients[0], tokens_per_minute=capacity)
        body = chat(content="hi", max_tokens=10)

        started = time.monotonic()
        responses = await asyncio.gather(
            *(
                clients[i % 2].post("/v1/chat/completions", json=body, headers=auth(team))
                for i in range(200)
            )
        )
        elapsed = time.monotonic() - started
    finally:
        for client in clients:
            await client.aclose()

    ok = [r for r in responses if r.status_code == 200]
    limited = [r for r in responses if r.status_code == 429]
    assert len(ok) + len(limited) == 200, {r.status_code for r in responses}
    assert ok and limited
    assert {r.headers["X-Gateway-Instance"] for r in ok} == instances  # both replicas served
    assert all(int(r.headers["Retry-After"]) >= 1 for r in limited)

    used = sum(r.json()["usage"]["total_tokens"] for r in ok)
    ceiling = capacity + capacity / 60 * elapsed
    assert used <= ceiling, f"{used} tokens used, limit {ceiling:.0f} over {elapsed:.2f}s"

    # The ledger agrees with what the clients saw.
    await wait_for_event(db, ok[-1].headers["X-Request-Id"])
    await asyncio.sleep(0.5)
    ledger_used = await db.fetchval(
        "SELECT COALESCE(SUM(prompt_tokens + completion_tokens), 0) FROM usage_events "
        "WHERE team_id = $1::uuid AND status = 'ok'",
        team.team_id,
    )
    assert ledger_used == used

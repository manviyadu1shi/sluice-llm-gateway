"""Token bucket limiter against a real Redis (the Lua script is the thing under test).

Uses Redis database 15 on the Compose Redis (published on localhost:6380), so it
never touches the gateway's data. Skipped if that Redis is not running.
"""

import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest
from redis.asyncio import Redis

from core.limiter import (
    LimiterUnavailable,
    TokenLimiter,
    bucket_key,
    retry_after_header,
    seconds_until_next_month,
)
from core.redis_client import make_redis

REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://localhost:6380/15")
BIG_BUDGET = 10**12


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
    client = make_redis(REDIS_URL)  # same pool setup as the gateway
    try:
        await client.ping()
    except Exception:
        await client.aclose()
        pytest.skip(f"Redis not reachable at {REDIS_URL}; run `make up` first")
    yield client
    await client.flushdb()
    await client.aclose()


def team() -> str:
    return f"team-{uuid.uuid4().hex[:8]}"


async def test_200_concurrent_requests_never_exceed_the_limit(redis: Redis) -> None:
    limiter = TokenLimiter(redis)
    capacity, cost, t = 600, 7, team()  # refills at 10 tokens per second
    started = time.monotonic()
    results = await asyncio.gather(
        *(limiter.reserve(t, capacity, BIG_BUDGET, cost) for _ in range(200))
    )
    elapsed = time.monotonic() - started
    allowed = sum(r.allowed for r in results)
    assert all(r.reason in ("ok", "rate_limited") for r in results)  # nothing failed open

    ceiling = capacity + (capacity / 60) * elapsed
    assert allowed * cost <= ceiling, (allowed, elapsed)
    assert allowed >= capacity // cost  # a full bucket was really available
    assert all(r.reason == "rate_limited" and r.retry_after_s > 0 for r in results if not r.allowed)
    assert float(await redis.hget(bucket_key(t), "tokens")) >= 0


async def test_reconcile_refunds_unused_tokens(redis: Redis) -> None:
    limiter = TokenLimiter(redis)
    t = team()
    first = await limiter.reserve(t, 100, BIG_BUDGET, 90)
    assert first.allowed
    assert not (await limiter.reserve(t, 100, BIG_BUDGET, 50)).allowed
    await limiter.reconcile(first, actual_tokens=20)  # 70 unused tokens come back
    assert (await limiter.reserve(t, 100, BIG_BUDGET, 50)).allowed


async def test_reconcile_never_overfills_the_bucket(redis: Redis) -> None:
    limiter = TokenLimiter(redis)
    t = team()
    r = await limiter.reserve(t, 100, BIG_BUDGET, 10)
    await limiter.reconcile(r, actual_tokens=-1000)  # absurd refund
    assert float(await redis.hget(bucket_key(t), "tokens")) <= 100


async def test_overuse_is_charged(redis: Redis) -> None:
    limiter = TokenLimiter(redis)
    t = team()
    r = await limiter.reserve(t, 100, BIG_BUDGET, 10)
    await limiter.reconcile(r, actual_tokens=60)  # used 50 more than reserved
    assert float(await redis.hget(bucket_key(t), "tokens")) < 45


async def test_retry_after_matches_refill_rate(redis: Redis) -> None:
    limiter = TokenLimiter(redis)
    t = team()
    await limiter.reserve(t, 60, BIG_BUDGET, 60)  # empty the bucket; refill 1 token/s
    denied = await limiter.reserve(t, 60, BIG_BUDGET, 10)
    assert not denied.allowed
    assert 9 <= denied.retry_after_s <= 10
    assert retry_after_header(denied.retry_after_s) == "10"


async def test_teams_have_separate_buckets(redis: Redis) -> None:
    limiter = TokenLimiter(redis)
    a, b = team(), team()
    assert (await limiter.reserve(a, 100, BIG_BUDGET, 100)).allowed
    assert not (await limiter.reserve(a, 100, BIG_BUDGET, 1)).allowed
    assert (await limiter.reserve(b, 100, BIG_BUDGET, 100)).allowed


async def test_request_bigger_than_bucket_is_refused_outright(redis: Redis) -> None:
    result = await TokenLimiter(redis).reserve(team(), 100, BIG_BUDGET, 101)
    assert (result.allowed, result.reason) == (False, "too_large")


async def test_monthly_budget(redis: Redis) -> None:
    limiter = TokenLimiter(redis)
    t = team()
    first = await limiter.reserve(t, 1000, 150, 100)
    assert first.allowed
    denied = await limiter.reserve(t, 1000, 150, 100)
    assert (denied.allowed, denied.reason) == (False, "monthly_budget")
    assert denied.retry_after_s > 0
    await limiter.reconcile(first, actual_tokens=40)  # only 40 really used
    assert (await limiter.reserve(t, 1000, 150, 100)).allowed


def test_seconds_until_next_month_handles_december() -> None:
    assert seconds_until_next_month(datetime(2026, 12, 31, 23, 59, tzinfo=UTC)) == 60


async def test_fail_open_and_fail_closed_when_redis_is_down() -> None:
    dead = Redis.from_url("redis://localhost:1/0", socket_connect_timeout=0.2)
    try:
        result = await TokenLimiter(dead, "open").reserve("t", 100, BIG_BUDGET, 10)
        assert (result.allowed, result.reason) == (True, "fail_open")
        await TokenLimiter(dead, "open").reconcile(result, 5)  # no-op, no error
        with pytest.raises(LimiterUnavailable):
            await TokenLimiter(dead, "closed").reserve("t", 100, BIG_BUDGET, 10)
    finally:
        await dead.aclose()

"""Fair scheduler against a real Redis (the Lua scripts are the thing under test).

Uses Redis database 14 on the Compose Redis (localhost:6380). Skipped if it is not running.
"""

import os
import uuid
from collections import Counter
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis

from core.redis_client import make_redis
from core.scheduler import FairScheduler

REDIS_URL = os.getenv("TEST_SCHED_REDIS_URL", "redis://localhost:6380/14")


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
    client = make_redis(REDIS_URL)
    try:
        await client.flushdb()
    except Exception:
        await client.aclose()
        pytest.skip(f"Redis not reachable at {REDIS_URL}; run `make up` first")
    yield client
    await client.flushdb()
    await client.aclose()


def chunks(n: int) -> list[tuple[str, int]]:
    job = str(uuid.uuid4())
    return [(job, i) for i in range(n)]


async def drain(s: FairScheduler, picks: int, cost: dict[str, int] | None = None) -> list[str]:
    """Pick and fully process `picks` chunks, charging `cost` tokens per team."""
    order = []
    for _ in range(picks):
        p = await s.pick("w1")
        if p is None:
            break
        await s.charge(p.team_id, (cost or {}).get(p.team_id, 100), 1)
        await s.ack(p.team_id, p.entry_id)
        order.append(p.team_id)
    return order


async def test_pick_returns_messages_and_none_when_empty(redis: Redis) -> None:
    s = FairScheduler(redis)
    assert await s.pick("w1") is None
    job_chunks = chunks(2)
    await s.enqueue("t1", job_chunks)
    first = await s.pick("w1")
    assert (first.team_id, first.job_id, first.idx) == ("t1", job_chunks[0][0], 0)
    assert await s.in_flight("t1") == 1
    await s.ack("t1", first.entry_id)
    assert await s.in_flight("t1") == 0
    assert (await s.pick("w1")).idx == 1
    assert await s.pick("w1") is None
    assert await s.queued() == {"t1": 0}


async def test_two_backlogged_teams_alternate(redis: Redis) -> None:
    s = FairScheduler(redis)
    await s.enqueue("heavy", chunks(10))
    await s.enqueue("light", chunks(3))
    order = await drain(s, 6)
    assert Counter(order) == {"heavy": 3, "light": 3}


async def test_light_team_is_not_starved_by_a_big_earlier_job(redis: Redis) -> None:
    s = FairScheduler(redis)
    await s.enqueue("heavy", chunks(50))
    await drain(s, 10)  # heavy has been served alone for a while
    lifted = await s.enqueue("light", chunks(2))
    assert lifted  # idle -> backlogged: counter raised to heavy's
    order = await drain(s, 6)
    # light's 2 chunks are done within the next 4 picks, not after heavy's 40.
    assert order[:4].count("light") == 2, order


async def test_lift_prevents_banked_credit(redis: Redis) -> None:
    s = FairScheduler(redis)
    await s.enqueue("heavy", chunks(50))
    await drain(s, 20)
    await s.enqueue("light", chunks(20))
    counters = await s.counters()
    assert counters["light"] == counters["heavy"]  # not 0, which would give it 20 picks in a row
    assert Counter(await drain(s, 10)) == {"heavy": 5, "light": 5}


async def test_weight_two_gets_twice_the_share(redis: Redis) -> None:
    s = FairScheduler(redis)
    await s.enqueue("w1team", chunks(30))
    await s.enqueue("w2team", chunks(30))
    order = []
    for _ in range(30):
        p = await s.pick("w")
        await s.charge(p.team_id, 100, 2 if p.team_id == "w2team" else 1)
        await s.ack(p.team_id, p.entry_id)
        order.append(p.team_id)
    assert Counter(order) == {"w2team": 20, "w1team": 10}


async def test_cheap_chunks_get_more_picks_than_expensive_ones(redis: Redis) -> None:
    """VTC is token-fair, not chunk-fair: a team with long prompts gets fewer chunks."""
    s = FairScheduler(redis)
    await s.enqueue("long", chunks(30))
    await s.enqueue("short", chunks(30))
    order = await drain(s, 20, cost={"long": 300, "short": 100})
    assert Counter(order) == {"short": 15, "long": 5}


async def test_fifo_mode_serves_in_arrival_order(redis: Redis) -> None:
    s = FairScheduler(redis, mode="fifo")
    await s.enqueue("heavy", chunks(5))
    await s.enqueue("light", chunks(2))
    assert await drain(s, 7) == ["heavy"] * 5 + ["light"] * 2


async def test_requeue_puts_chunk_back(redis: Redis) -> None:
    s = FairScheduler(redis)
    await s.enqueue("t1", chunks(1))
    p = await s.pick("w1")
    await s.requeue(p)
    assert await s.in_flight("t1") == 0
    again = await s.pick("w2")
    assert (again.job_id, again.idx) == (p.job_id, p.idx)
    assert again.entry_id != p.entry_id


async def test_drifted_queue_count_is_repaired(redis: Redis) -> None:
    s = FairScheduler(redis)
    await s.enqueue("t1", chunks(1))
    await redis.hset("sluice:batch:queued", "t1", 5)  # simulate drift
    assert (await s.pick("w1")) is not None
    assert await s.pick("w1") is None  # stream empty: count repaired to 0
    assert await s.queued() == {"t1": 0}

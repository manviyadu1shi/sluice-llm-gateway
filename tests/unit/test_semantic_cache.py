"""Semantic cache logic, using hand-made vectors with known similarity.

Lookups and stores run against the Compose Redis (database 13 on localhost:6380);
skipped if it is not running. The embedder is tested with a fake HTTP endpoint.
"""

import asyncio
import json
import math
import os
from collections.abc import AsyncIterator

import httpx
import numpy as np
import pytest
from redis.asyncio import Redis

from core.redis_client import make_redis
from core.semantic_cache import Embedder, SemanticCache, fingerprint, last_user_text

REDIS_URL = os.getenv("TEST_SEMANTIC_REDIS_URL", "redis://localhost:6380/13")
DIM = 768
ANSWER = {"choices": [{"message": {"content": "Paris"}}], "usage": {}}


def vec_at(cos: float) -> np.ndarray:
    """A unit vector whose cosine similarity with BASE is exactly `cos`."""
    v = np.zeros(DIM, dtype=np.float32)
    v[0], v[1] = cos, math.sqrt(1 - cos**2)
    return v


BASE = vec_at(1.0)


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


def msgs(*texts: str, system: str | None = None) -> list[dict]:
    out = [{"role": "system", "content": system}] if system else []
    return out + [{"role": "user", "content": t} for t in texts]


def test_only_a_final_plain_text_user_message_is_embedded() -> None:
    assert last_user_text(msgs("  hi there ")) == "hi there"
    assert last_user_text([{"role": "assistant", "content": "x"}]) is None
    assert last_user_text([{"role": "user", "content": [{"type": "text", "text": "x"}]}]) is None
    assert last_user_text([]) is None


def test_fingerprint_covers_everything_except_the_last_message() -> None:
    base = fingerprint("mock-a", msgs("What is the capital of France?"), 50)
    assert fingerprint("mock-a", msgs("Capital of France?"), 50) == base
    assert fingerprint("mock-b", msgs("What is the capital of France?"), 50) != base
    assert fingerprint("mock-a", msgs("What is the capital of France?"), 51) != base
    assert fingerprint("mock-a", msgs("Q", system="Answer in French"), 50) != fingerprint(
        "mock-a", msgs("Q", system="Answer in German"), 50
    )
    assert fingerprint("mock-a", msgs("Q"), 50, {"top_p": 0.5}) != fingerprint(
        "mock-a", msgs("Q"), 50
    )


async def test_one_team_never_sees_another_teams_entries(redis: Redis) -> None:
    cache = SemanticCache(redis)
    await cache.store("team-a", "fp", BASE, ANSWER)
    assert await cache.lookup("team-b", "fp", BASE) is None  # identical vector, other team
    hit = await cache.lookup("team-a", "fp", BASE)
    assert hit is not None and hit.response == ANSWER
    assert hit.similarity == pytest.approx(1.0)
    assert await redis.exists(SemanticCache.key("team-b")) == 0


async def test_hit_only_above_the_threshold(redis: Redis) -> None:
    cache = SemanticCache(redis, threshold=0.95)
    await cache.store("t", "fp", BASE, ANSWER)
    hit = await cache.lookup("t", "fp", vec_at(0.951))
    assert hit is not None and hit.similarity == pytest.approx(0.951, abs=1e-6)
    assert await cache.lookup("t", "fp", vec_at(0.949)) is None


async def test_best_match_wins(redis: Redis) -> None:
    cache = SemanticCache(redis, threshold=0.9)
    await cache.store("t", "fp", vec_at(0.91), {"answer": "weaker"})
    await cache.store("t", "fp", vec_at(0.99), {"answer": "closest"})
    assert (await cache.lookup("t", "fp", BASE)).response == {"answer": "closest"}


async def test_different_fingerprint_never_matches(redis: Redis) -> None:
    cache = SemanticCache(redis)
    await cache.store("t", "fp-model-a", BASE, ANSWER)
    assert await cache.lookup("t", "fp-model-b", BASE) is None


async def test_only_the_500_most_recent_entries_are_kept(redis: Redis) -> None:
    cache = SemanticCache(redis)
    await cache.store("t", "oldest", BASE, ANSWER)
    for _ in range(500):
        await cache.store("t", "newer", vec_at(0.0), ANSWER)
    assert await redis.llen(SemanticCache.key("t")) == 500
    assert await cache.lookup("t", "oldest", BASE) is None  # pushed out


async def test_expired_entries_are_ignored(redis: Redis) -> None:
    cache = SemanticCache(redis, ttl_s=1)
    await cache.store("t", "fp", BASE, ANSWER)
    await asyncio.sleep(1.1)
    assert await cache.lookup("t", "fp", BASE) is None


async def test_redis_failure_is_a_miss_not_an_error() -> None:
    dead = Redis.from_url("redis://localhost:1/0", socket_connect_timeout=0.2)
    try:
        cache = SemanticCache(dead)
        assert await cache.lookup("t", "fp", BASE) is None
        await cache.store("t", "fp", BASE, ANSWER)  # must not raise
    finally:
        await dead.aclose()


async def test_embedder_prefixes_and_normalises() -> None:
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return httpx.Response(200, json={"data": [{"embedding": [3.0, 4.0]}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        vectors = await Embedder(http, "http://ollama/v1/").embed(["hello"])
    assert seen == {"model": "nomic-embed-text", "input": ["search_query: hello"]}
    assert np.allclose(vectors[0], [0.6, 0.8])

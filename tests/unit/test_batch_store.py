"""Leases and idempotent result writes, against the Compose Postgres (localhost:5433).

Skipped if Postgres is not running. Creates its own team and job rows.
"""

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from decimal import Decimal

import asyncpg
import pytest

from core import batch_store as store
from core.ledger import UsageEvent

DATABASE_URL = os.getenv("TEST_DATABASE_URL", "postgresql://sluice:sluice@localhost:5433/sluice")


@pytest.fixture
async def pool() -> AsyncIterator[asyncpg.Pool]:
    try:
        p = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=4, timeout=2)
        await p.fetchval("SELECT 1 FROM batch_jobs LIMIT 1")
    except Exception:
        pytest.skip("Postgres with migrations not reachable; run `make up` first")
    yield p
    await p.close()


async def new_job(pool: asyncpg.Pool, n_items: int = 25) -> tuple[str, list[dict]]:
    team_id = await pool.fetchval(
        "INSERT INTO teams (name, tokens_per_minute, monthly_token_budget) "
        "VALUES ($1, 1000, 100000) RETURNING id",
        f"unit-{uuid.uuid4().hex[:8]}",
    )
    items = [
        {"line": i + 1, "custom_id": f"c{i}", "model": "mock-a", "body": {"messages": []}}
        for i in range(n_items)
    ]
    job_id, n_chunks = await store.create_job(pool, str(team_id), None, "mock-a", items)
    assert n_chunks == 2  # 25 items -> chunks of 20 and 5
    return job_id, items


async def test_chunking_and_lease_fields(pool: asyncpg.Pool) -> None:
    job_id, _ = await new_job(pool)
    chunk = await store.lease(pool, job_id, 1, "w1", 30)
    assert chunk is not None
    assert (chunk.attempts, len(chunk.items), chunk.weight) == (1, 5, 1)
    assert chunk.items[0]["custom_id"] == "c20"


async def test_live_lease_cannot_be_taken_but_expired_one_can(pool: asyncpg.Pool) -> None:
    job_id, _ = await new_job(pool)
    assert await store.lease(pool, job_id, 0, "w1", 0.3) is not None
    assert await store.lease(pool, job_id, 0, "w2", 30) is None  # w1's lease is live
    await asyncio.sleep(0.4)
    taken = await store.lease(pool, job_id, 0, "w2", 30)
    assert taken is not None and taken.attempts == 2
    first = store.LeasedChunk(job_id, 0, "", None, 1, 1, 1, [], None)
    assert not await store.renew(pool, first, "w1", 30)  # w1 lost it
    assert await store.renew(pool, taken, "w2", 30)


async def test_concurrent_lease_attempts_have_one_winner(pool: asyncpg.Pool) -> None:
    job_id, _ = await new_job(pool)
    results = await asyncio.gather(*(store.lease(pool, job_id, 0, f"w{i}", 30) for i in range(10)))
    assert sum(r is not None for r in results) == 1


async def test_writing_the_same_result_twice_keeps_one_row(pool: asyncpg.Pool) -> None:
    job_id, items = await new_job(pool)
    chunk = await store.lease(pool, job_id, 0, "w1", 30)
    for _ in range(2):  # e.g. a chunk processed again after a lost lease
        await store.save_result(pool, chunk, items[0], "ok", "mock-a", {"n": 1})
    await store.save_result(pool, chunk, items[0], "error", error="late duplicate")
    rows = await pool.fetch(
        "SELECT status FROM batch_results WHERE job_id = $1::uuid AND custom_id = 'c0'", job_id
    )
    assert [r["status"] for r in rows] == ["ok"]  # first write wins
    assert await store.finished_ids(pool, job_id, ["c0", "c1"]) == {"c0"}


async def test_dead_letter_only_fills_missing_results(pool: asyncpg.Pool) -> None:
    job_id, items = await new_job(pool)
    chunk = await store.lease(pool, job_id, 0, "w1", 30)
    await store.save_result(pool, chunk, items[0], "ok", "mock-a", {"n": 1})
    await store.dead_letter(pool, chunk, "w1", "gave up")
    counts = dict(
        await pool.fetch(
            "SELECT status, count(*) FROM batch_results WHERE job_id = $1::uuid GROUP BY status",
            job_id,
        )
    )
    assert counts == {"ok": 1, "error": 19}
    assert (await store.chunk_state(pool, job_id, 0))[0] == "failed"


async def test_release_does_not_count_the_interrupted_attempt(pool: asyncpg.Pool) -> None:
    job_id, _ = await new_job(pool)
    chunk = await store.lease(pool, job_id, 0, "w1", 30)
    await store.release(pool, chunk, "w1")
    again = await store.lease(pool, job_id, 0, "w2", 30)
    assert again.attempts == 1


async def test_orphan_candidates_skip_live_and_finished_chunks(pool: asyncpg.Pool) -> None:
    job_id, _ = await new_job(pool)
    chunk = await store.lease(pool, job_id, 0, "w1", 30)  # live lease
    team_refs = next(
        refs
        for refs in (await store.orphan_candidates(pool)).values()
        if any(j == job_id for j, _ in refs)
    )
    assert [(j, i) for j, i in team_refs if j == job_id] == [(job_id, 1)]
    await store.complete(pool, chunk, "w1", {})
    assert (await store.chunk_state(pool, job_id, 0)) == ("done", False)


def usage_event(team_id: str, request_id: str) -> UsageEvent:
    return UsageEvent(
        team_id=team_id,
        key_id=None,
        request_id=request_id,
        model="mock-a",
        provider="mock-a",
        status="ok",
        cache_hit=False,
        prompt_tokens=3,
        completion_tokens=4,
        cost_usd=Decimal("0.00001"),
        latency_ms=5,
    )


async def test_result_and_ledger_row_are_written_together(pool: asyncpg.Pool) -> None:
    job_id, items = await new_job(pool)
    chunk = await store.lease(pool, job_id, 0, "w1", 30)
    request_id = f"batch-{job_id}-c0"
    event = usage_event(chunk.team_id, request_id)
    await store.save_result(pool, chunk, items[0], "ok", "mock-a", {"n": 1}, event=event)
    assert (
        await pool.fetchval("SELECT count(*) FROM usage_events WHERE request_id = $1", request_id)
        == 1
    )
    assert await store.finished_ids(pool, job_id, ["c0"]) == {"c0"}


async def test_failed_ledger_write_rolls_back_the_result(pool: asyncpg.Pool) -> None:
    """Regression: a crash between two separate writes left a result with no ledger
    row, and the re-run skipped the line, so its usage was never recorded."""
    job_id, items = await new_job(pool)
    chunk = await store.lease(pool, job_id, 0, "w1", 30)
    bad_event = usage_event(str(uuid.uuid4()), f"batch-{job_id}-c0")  # unknown team: FK error
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await store.save_result(pool, chunk, items[0], "ok", "mock-a", {"n": 1}, event=bad_event)
    assert await store.finished_ids(pool, job_id, ["c0"]) == set()  # the line will be redone

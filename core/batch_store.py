"""Postgres access for batch jobs: the source of truth for every chunk and result.

Leases: a worker owns a chunk by setting `lease_owner` and `lease_expires_at` in
one conditional UPDATE. Only a pending chunk, or a leased one whose lease has run
out, can be taken, so two workers can never both hold a live lease. The holder
keeps renewing the lease while it works; if it dies, the lease simply expires.

Results are inserted with ON CONFLICT (job_id, custom_id) DO NOTHING, which makes
processing a chunk twice harmless. A result and its ledger row are written in ONE
transaction: a crash between two separate writes would leave a result with no
ledger row, and a re-run would skip that line (it has a result), so its usage
would never be billed.
"""

import json
from dataclasses import dataclass
from typing import Any

import asyncpg

from core.ledger import INSERT_SQL as LEDGER_INSERT_SQL
from core.ledger import UsageEvent, event_args

CHUNK_SIZE = 20


@dataclass
class LeasedChunk:
    job_id: str
    idx: int
    team_id: str
    key_id: str | None
    weight: int
    monthly_budget: int
    attempts: int
    items: list[dict[str, Any]]
    last_error: str | None


async def create_job(
    pool: asyncpg.Pool, team_id: str, key_id: str, model: str, items: list[dict[str, Any]]
) -> tuple[str, int]:
    """Store a job and its chunks in one transaction. Returns (job_id, chunk count)."""
    chunks = [items[i : i + CHUNK_SIZE] for i in range(0, len(items), CHUNK_SIZE)]
    async with pool.acquire() as conn, conn.transaction():
        job_id = await conn.fetchval(
            """
            INSERT INTO batch_jobs (team_id, key_id, model, total_items, total_chunks)
            VALUES ($1::uuid, $2::uuid, $3, $4, $5) RETURNING id
            """,
            team_id,
            key_id,
            model,
            len(items),
            len(chunks),
        )
        await conn.executemany(
            "INSERT INTO batch_chunks (job_id, idx, items) VALUES ($1, $2, $3::jsonb)",
            [(job_id, i, json.dumps(chunk)) for i, chunk in enumerate(chunks)],
        )
    return str(job_id), len(chunks)


async def lease(
    pool: asyncpg.Pool, job_id: str, idx: int, owner: str, lease_s: float
) -> LeasedChunk | None:
    """Take the chunk if nobody holds a live lease on it. Counts one attempt."""
    row = await pool.fetchrow(
        """
        UPDATE batch_chunks c
        SET status = 'leased', lease_owner = $3, attempts = c.attempts + 1,
            lease_expires_at = now() + make_interval(secs => $4), updated_at = now()
        FROM batch_jobs j JOIN teams t ON t.id = j.team_id
        WHERE c.job_id = $1::uuid AND c.idx = $2 AND j.id = c.job_id
          AND (c.status = 'pending' OR (c.status = 'leased' AND c.lease_expires_at < now()))
        RETURNING c.items, c.attempts, c.last_error, j.team_id, j.key_id,
                  t.scheduling_weight, t.monthly_token_budget
        """,
        job_id,
        idx,
        owner,
        lease_s,
    )
    if row is None:
        return None
    return LeasedChunk(
        job_id=job_id,
        idx=idx,
        team_id=str(row["team_id"]),
        key_id=str(row["key_id"]) if row["key_id"] else None,
        weight=row["scheduling_weight"],
        monthly_budget=row["monthly_token_budget"],
        attempts=row["attempts"],
        items=json.loads(row["items"]),
        last_error=row["last_error"],
    )


async def renew(pool: asyncpg.Pool, chunk: LeasedChunk, owner: str, lease_s: float) -> bool:
    """Extend our lease. False means we lost it (it expired and someone took over)."""
    status = await pool.execute(
        """
        UPDATE batch_chunks SET lease_expires_at = now() + make_interval(secs => $4)
        WHERE job_id = $1::uuid AND idx = $2 AND lease_owner = $3 AND status = 'leased'
        """,
        chunk.job_id,
        chunk.idx,
        owner,
        lease_s,
    )
    return status.endswith(" 1")


async def retry_lease(
    pool: asyncpg.Pool, chunk: LeasedChunk, owner: str, lease_s: float, error: str
) -> bool:
    """Start the next attempt while still holding the lease."""
    status = await pool.execute(
        """
        UPDATE batch_chunks
        SET attempts = attempts + 1, last_error = $5, updated_at = now(),
            lease_expires_at = now() + make_interval(secs => $4)
        WHERE job_id = $1::uuid AND idx = $2 AND lease_owner = $3 AND status = 'leased'
        """,
        chunk.job_id,
        chunk.idx,
        owner,
        lease_s,
        error,
    )
    if status.endswith(" 1"):
        chunk.attempts += 1
        chunk.last_error = error
        return True
    return False


async def release(pool: asyncpg.Pool, chunk: LeasedChunk, owner: str) -> None:
    """Hand a chunk back on shutdown. The interrupted attempt is not counted."""
    await pool.execute(
        """
        UPDATE batch_chunks
        SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
            attempts = GREATEST(attempts - 1, 0), updated_at = now()
        WHERE job_id = $1::uuid AND idx = $2 AND lease_owner = $3 AND status = 'leased'
        """,
        chunk.job_id,
        chunk.idx,
        owner,
    )


async def finished_ids(pool: asyncpg.Pool, job_id: str, custom_ids: list[str]) -> set[str]:
    rows = await pool.fetch(
        "SELECT custom_id FROM batch_results WHERE job_id = $1::uuid AND custom_id = ANY($2)",
        job_id,
        custom_ids,
    )
    return {r["custom_id"] for r in rows}


async def save_result(
    pool: asyncpg.Pool,
    chunk: LeasedChunk,
    item: dict[str, Any],
    status: str,
    provider: str | None = None,
    response: dict[str, Any] | None = None,
    error: str | None = None,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    event: UsageEvent | None = None,
) -> None:
    """Insert a line's result and, if given, its ledger row, atomically."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            """
            INSERT INTO batch_results (job_id, custom_id, line, chunk_idx, status, provider,
                                       response, error, prompt_tokens, completion_tokens)
            VALUES ($1::uuid, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10)
            ON CONFLICT (job_id, custom_id) DO NOTHING
            """,
            chunk.job_id,
            item["custom_id"],
            item["line"],
            chunk.idx,
            status,
            provider,
            json.dumps(response) if response is not None else None,
            error,
            prompt_tokens,
            completion_tokens,
        )
        if event is not None:
            await conn.execute(LEDGER_INSERT_SQL, *event_args(event))


async def complete(
    pool: asyncpg.Pool, chunk: LeasedChunk, owner: str, summary: dict[str, Any]
) -> None:
    await pool.execute(
        """
        UPDATE batch_chunks
        SET status = 'done', result = $4::jsonb, lease_owner = NULL,
            lease_expires_at = NULL, updated_at = now()
        WHERE job_id = $1::uuid AND idx = $2 AND lease_owner = $3 AND status = 'leased'
        """,
        chunk.job_id,
        chunk.idx,
        owner,
        json.dumps(summary),
    )


async def dead_letter(pool: asyncpg.Pool, chunk: LeasedChunk, owner: str, error: str) -> None:
    """Give up on a chunk: every line without a result gets an error result."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.executemany(
            """
            INSERT INTO batch_results (job_id, custom_id, line, chunk_idx, status, error)
            VALUES ($1::uuid, $2, $3, $4, 'error', $5)
            ON CONFLICT (job_id, custom_id) DO NOTHING
            """,
            [(chunk.job_id, i["custom_id"], i["line"], chunk.idx, error) for i in chunk.items],
        )
        await conn.execute(
            """
            UPDATE batch_chunks
            SET status = 'failed', last_error = $4, lease_owner = NULL,
                lease_expires_at = NULL, updated_at = now()
            WHERE job_id = $1::uuid AND idx = $2 AND lease_owner = $3
            """,
            chunk.job_id,
            chunk.idx,
            owner,
            error,
        )


async def chunk_state(pool: asyncpg.Pool, job_id: str, idx: int) -> tuple[str, bool] | None:
    """(status, lease_still_valid) for the reaper."""
    row = await pool.fetchrow(
        """
        SELECT status, (status = 'leased' AND lease_expires_at > now()) AS live
        FROM batch_chunks WHERE job_id = $1::uuid AND idx = $2
        """,
        job_id,
        idx,
    )
    return (row["status"], row["live"]) if row else None


async def orphan_candidates(pool: asyncpg.Pool) -> dict[str, list[tuple[str, int]]]:
    """Unfinished chunks nobody is working on, grouped by team."""
    rows = await pool.fetch(
        """
        SELECT j.team_id, c.job_id, c.idx
        FROM batch_chunks c JOIN batch_jobs j ON j.id = c.job_id
        WHERE c.status = 'pending' OR (c.status = 'leased' AND c.lease_expires_at < now())
        ORDER BY j.created_at, c.idx
        """
    )
    out: dict[str, list[tuple[str, int]]] = {}
    for r in rows:
        out.setdefault(str(r["team_id"]), []).append((str(r["job_id"]), r["idx"]))
    return out

"""Batch jobs survive crashes and restarts (these tests drive Docker and are slow).

1. `docker kill` the worker holding a chunk mid-job: the lease expires, the
   reaper requeues the chunk, the job finishes with no duplicate results.
2. Restart every service mid-job (graceful): the job resumes and finishes.
3. Kill every service mid-job (crash) and start it again: same.
"""

import asyncio
from pathlib import Path

import asyncpg
import httpx

from tests.integration.conftest import (
    DATABASE_URL,
    GATEWAY_URL,
    MOCK_B_URL,
    TeamKey,
    batch_status,
    create_team_key,
    jsonl,
    submit_batch,
    wait_for_batch,
)

ROOT = Path(__file__).resolve().parents[2]
PROMPTS = 400  # 20 chunks; at 100 ms per prompt and 4 in parallel, ~0.5 s per chunk


async def run(*cmd: str, check: bool = True) -> None:
    proc = await asyncio.create_subprocess_exec(
        *cmd, cwd=ROOT, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
    )
    out, _ = await proc.communicate()
    if check and proc.returncode != 0:
        raise AssertionError(f"{' '.join(cmd)} failed: {out.decode()[-500:]}")


async def start_slow_job(gateway: httpx.AsyncClient) -> tuple[TeamKey, str]:
    async with httpx.AsyncClient(base_url=MOCK_B_URL) as mock_b:
        await mock_b.post("/admin/behavior", json={"latency_ms": 100})
    team = await create_team_key(gateway)
    job = await submit_batch(gateway, team, jsonl(PROMPTS), model="mock-b")
    for _ in range(400):
        if (await batch_status(gateway, team, job["id"]))["chunks"]["done"] >= 2:
            return team, job["id"]
        await asyncio.sleep(0.05)
    raise AssertionError("job did not start")


async def assert_exactly_once(job_id: str) -> None:
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        results = await conn.fetchrow(
            "SELECT count(*) AS n, count(DISTINCT custom_id) AS distinct_ids, "
            "count(*) FILTER (WHERE status = 'ok') AS ok "
            "FROM batch_results WHERE job_id = $1::uuid",
            job_id,
        )
        ledger = await conn.fetchval(
            "SELECT count(*) FROM usage_events WHERE request_id LIKE $1", f"batch-{job_id}-%"
        )
    finally:
        await conn.close()
    assert (results["n"], results["distinct_ids"], results["ok"]) == (PROMPTS, PROMPTS, PROMPTS)
    assert ledger == PROMPTS


async def wait_for_gateway(timeout_s: float = 90) -> None:
    async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=5) as client:
        for _ in range(int(timeout_s * 2)):
            try:
                if (await client.get("/healthz")).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.5)
    raise AssertionError("gateway did not come back")


async def test_killing_a_worker_mid_chunk_loses_nothing_and_duplicates_nothing(
    gateway: httpx.AsyncClient, mock_a: httpx.AsyncClient
) -> None:
    team, job_id = await start_slow_job(gateway)

    conn = await asyncpg.connect(DATABASE_URL)
    owner = None
    for _ in range(100):
        row = await conn.fetchrow(
            "SELECT idx, lease_owner FROM batch_chunks "
            "WHERE job_id = $1::uuid AND status = 'leased' LIMIT 1",
            job_id,
        )
        if row:
            victim_idx, owner = row["idx"], row["lease_owner"]
            break
        await asyncio.sleep(0.05)
    assert owner, "no chunk was leased"
    container = owner.split("-")[0]  # consumer names start with the container hostname
    await run("docker", "kill", container)
    try:
        done = await wait_for_batch(gateway, team, job_id, timeout_s=120)
        assert done["items"]["ok"] == PROMPTS
        attempts = await conn.fetchval(
            "SELECT attempts FROM batch_chunks WHERE job_id = $1::uuid AND idx = $2",
            job_id,
            victim_idx,
        )
        assert attempts >= 2  # the killed worker's chunk really was taken over
        await assert_exactly_once(job_id)
    finally:
        await conn.close()
        await run("docker", "start", container, check=False)


async def test_restarting_every_service_mid_job_resumes_it(gateway: httpx.AsyncClient) -> None:
    team, job_id = await start_slow_job(gateway)
    await run("docker", "compose", "restart")  # graceful: SIGTERM to everything, then start again
    await wait_for_gateway()
    async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=30) as fresh:
        done = await wait_for_batch(fresh, team, job_id, timeout_s=120)
    assert done["items"]["ok"] == PROMPTS
    await assert_exactly_once(job_id)


async def test_killing_every_service_mid_job_then_starting_again_resumes_it(
    gateway: httpx.AsyncClient,
) -> None:
    team, job_id = await start_slow_job(gateway)
    # Crash: no graceful hand-back, and Redis and Postgres are killed too.
    await run("docker", "compose", "kill")
    await run("docker", "compose", "up", "-d", "--wait")
    await wait_for_gateway()
    async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=30) as fresh:
        done = await wait_for_batch(fresh, team, job_id, timeout_s=150)
    assert done["items"]["ok"] == PROMPTS
    await assert_exactly_once(job_id)

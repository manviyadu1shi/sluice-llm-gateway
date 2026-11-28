"""Measure batch fairness: does a small job wait behind a big one?

Scenario: team "heavy" submits a 1000-prompt job; once it is running, team
"light" submits a 20-prompt job. Both use mock-b with 50 ms latency per prompt.
Timings are read from chunk completion timestamps in Postgres.

Run against the Compose stack:
    uv run python -m loadtest.batch_fairness
To compare with first-come-first-served, restart the workers in fifo mode first:
    SCHEDULER_MODE=fifo docker compose up -d worker
    uv run python -m loadtest.batch_fairness
    docker compose up -d worker            # back to fair

All numbers are from the mock provider, not a real model.
"""

import asyncio
import json
import os
import uuid

import asyncpg
import httpx

GATEWAY = os.getenv("GATEWAY_URL", "http://localhost:8000")
MOCK_B = os.getenv("MOCK_B_URL", "http://localhost:8102")
DATABASE_URL = os.getenv("TEST_DATABASE_URL", "postgresql://sluice:sluice@localhost:5433/sluice")
ADMIN = {"X-Admin-Key": os.getenv("ADMIN_API_KEY", "dev-admin-key")}
HEAVY_PROMPTS, LIGHT_PROMPTS, LATENCY_MS = 1000, 20, 50

TIMINGS_SQL = """
WITH light AS (
    SELECT j.created_at AS submitted, max(c.updated_at) AS finished
    FROM batch_jobs j JOIN batch_chunks c ON c.job_id = j.id
    WHERE j.id = $2::uuid GROUP BY j.created_at
)
SELECT extract(epoch FROM light.finished - light.submitted) AS light_wait_s,
       (SELECT count(*) FROM batch_chunks WHERE job_id = $1::uuid
          AND updated_at <= light.submitted) AS heavy_done_at_submit,
       (SELECT count(*) FROM batch_chunks WHERE job_id = $1::uuid
          AND updated_at <= light.finished) AS heavy_done_when_light_finished,
       (SELECT count(*) FROM batch_chunks WHERE job_id = $1::uuid) AS heavy_chunks,
       (SELECT extract(epoch FROM max(c.updated_at) - j.created_at)
          FROM batch_jobs j JOIN batch_chunks c ON c.job_id = j.id
          WHERE j.id = $1::uuid GROUP BY j.created_at) AS heavy_total_s
FROM light
"""


def batch_file(n: int, prefix: str) -> str:
    return "\n".join(
        json.dumps(
            {
                "custom_id": f"{prefix}{i}",
                "messages": [{"role": "user", "content": f"{prefix} question {i}"}],
                "max_tokens": 20,
            }
        )
        for i in range(n)
    )


async def new_key(client: httpx.AsyncClient, name: str) -> dict[str, str]:
    team = await client.post(
        "/admin/teams",
        headers=ADMIN,
        json={
            "name": f"{name}-{uuid.uuid4().hex[:6]}",
            "tokens_per_minute": 100_000,
            "monthly_token_budget": 100_000_000,
        },
    )
    key = await client.post("/admin/keys", headers=ADMIN, json={"team_id": team.json()["id"]})
    return {"Authorization": f"Bearer {key.json()['key']}"}


async def wait_done(client: httpx.AsyncClient, auth: dict, job_id: str, min_chunks: int) -> None:
    for _ in range(3000):
        status = (await client.get(f"/v1/batches/{job_id}", headers=auth)).json()
        if status["chunks"]["done"] + status["chunks"]["failed"] >= min_chunks:
            return
        await asyncio.sleep(0.05)
    raise TimeoutError(job_id)


async def run_scenario() -> dict[str, float]:
    """Run the scenario once against whatever scheduler mode the workers use."""
    async with httpx.AsyncClient(base_url=GATEWAY, timeout=60) as client:
        await httpx.AsyncClient().post(f"{MOCK_B}/admin/behavior", json={"latency_ms": LATENCY_MS})
        try:
            heavy, light = await new_key(client, "heavy"), await new_key(client, "light")
            heavy_job = (
                await client.post(
                    "/v1/batches?model=mock-b",
                    content=batch_file(HEAVY_PROMPTS, "h"),
                    headers=heavy,
                )
            ).json()
            await wait_done(client, heavy, heavy_job["id"], 3)
            light_job = (
                await client.post(
                    "/v1/batches?model=mock-b",
                    content=batch_file(LIGHT_PROMPTS, "l"),
                    headers=light,
                )
            ).json()
            await wait_done(client, light, light_job["id"], 1)
            await wait_done(client, heavy, heavy_job["id"], heavy_job["chunks"]["total"])
        finally:
            await httpx.AsyncClient().post(f"{MOCK_B}/admin/behavior", json={})

    conn = await asyncpg.connect(DATABASE_URL)
    row = await conn.fetchrow(TIMINGS_SQL, heavy_job["id"], light_job["id"])
    await conn.close()
    return {
        "heavy_prompts": HEAVY_PROMPTS,
        "heavy_chunks": row["heavy_chunks"],
        "light_prompts": LIGHT_PROMPTS,
        "latency_ms": LATENCY_MS,
        "light_wait_s": float(row["light_wait_s"]),
        "heavy_done_at_submit": row["heavy_done_at_submit"],
        "heavy_done_when_light_finished": row["heavy_done_when_light_finished"],
        "heavy_total_s": float(row["heavy_total_s"]),
    }


async def main() -> None:
    r = await run_scenario()
    print(f"heavy job: {r['heavy_prompts']} prompts in {r['heavy_chunks']} chunks")
    print(
        f"light job: {r['light_prompts']} prompts in 1 chunk (mock-b, {r['latency_ms']} ms/prompt)"
    )
    print(f"light job finished {r['light_wait_s']:.2f}s after it was submitted")
    print(
        f"heavy chunks done: {r['heavy_done_at_submit']} when light was submitted, "
        f"{r['heavy_done_when_light_finished']} when light finished"
    )
    print(f"heavy job total time: {r['heavy_total_s']:.2f}s")


if __name__ == "__main__":
    asyncio.run(main())

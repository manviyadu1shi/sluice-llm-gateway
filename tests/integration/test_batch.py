"""Block 3 checks against the running stack: jobs, results, dead letters, fairness."""

import asyncio

import asyncpg
import httpx

from tests.integration.conftest import (
    MOCK_B_URL,
    batch_results,
    batch_status,
    create_team_key,
    jsonl,
    submit_batch,
    wait_for_batch,
)


async def test_500_prompt_job_finishes(
    gateway: httpx.AsyncClient, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    team = await create_team_key(gateway)
    job = await submit_batch(gateway, team, jsonl(500))
    assert (job["status"], job["chunks"]["total"], job["items"]["total"]) == ("queued", 25, 500)

    done = await wait_for_batch(gateway, team, job["id"])
    assert done["items"] == {"total": 500, "ok": 500, "error": 0, "remaining": 0}
    assert done["chunks"]["done"] == 25 and done["completed_at"]

    results = await batch_results(gateway, team, job["id"])
    assert [r["custom_id"] for r in results] == [f"q{i}" for i in range(500)]  # file order
    assert all(r["status"] == "ok" and r["response"]["choices"] for r in results)

    ledger = await db.fetchval(
        "SELECT count(*) FROM usage_events WHERE request_id LIKE $1", f"batch-{job['id']}-%"
    )
    assert ledger == 500


async def test_jobs_are_private_to_their_team(gateway: httpx.AsyncClient) -> None:
    owner = await create_team_key(gateway)
    other = await create_team_key(gateway)
    job = await submit_batch(gateway, owner, jsonl(3))
    for path in (f"/v1/batches/{job['id']}", f"/v1/batches/{job['id']}/results"):
        resp = await gateway.get(path, headers={"Authorization": f"Bearer {other.key}"})
        assert resp.status_code == 404
    await wait_for_batch(gateway, owner, job["id"])


async def test_invalid_file_is_rejected_with_line_number(gateway: httpx.AsyncClient) -> None:
    team = await create_team_key(gateway)
    resp = await gateway.post(
        "/v1/batches",
        content=jsonl(2) + "\n{oops",
        headers={"Authorization": f"Bearer {team.key}"},
    )
    assert resp.status_code == 400
    assert "line 3" in resp.json()["detail"]


async def test_failing_chunk_is_dead_lettered_and_the_rest_continues(
    gateway: httpx.AsyncClient, mock_a: httpx.AsyncClient
) -> None:
    # Chunk 0 uses mock-a with no fallback, which always errors; chunk 1 uses mock-b.
    await mock_a.post("/admin/behavior", json={"error_rate": 1.0})
    body = jsonl(20, "bad", model="mock-a-direct") + "\n" + jsonl(20, "good", model="mock-b")
    team = await create_team_key(gateway)
    job = await submit_batch(gateway, team, body)

    done = await wait_for_batch(gateway, team, job["id"], timeout_s=90)
    assert done["chunks"] == {"total": 2, "pending": 0, "leased": 0, "done": 1, "failed": 1}
    assert done["items"] == {"total": 40, "ok": 20, "error": 20, "remaining": 0}

    results = {r["custom_id"]: r for r in await batch_results(gateway, team, job["id"])}
    assert "failed after 4 attempts" in results["bad0"]["error"]
    assert results["good0"]["status"] == "ok"


FAIRNESS_SQL = """
WITH light AS (
    SELECT j.created_at AS submitted, max(c.updated_at) AS finished
    FROM batch_jobs j JOIN batch_chunks c ON c.job_id = j.id
    WHERE j.id = $2::uuid GROUP BY j.created_at
)
SELECT extract(epoch FROM light.finished - light.submitted) AS light_wait_s,
       (SELECT count(*) FROM batch_chunks c
        WHERE c.job_id = $1::uuid AND c.updated_at <= light.submitted) AS heavy_done_at_submit,
       (SELECT count(*) FROM batch_chunks c
        WHERE c.job_id = $1::uuid AND c.updated_at <= light.finished) AS heavy_done_by_then,
       (SELECT extract(epoch FROM max(c.updated_at) - j.created_at)
        FROM batch_jobs j JOIN batch_chunks c ON c.job_id = j.id
        WHERE j.id = $1::uuid GROUP BY j.created_at) AS heavy_total_s
FROM light
"""


async def test_heavy_team_does_not_starve_light_team(
    gateway: httpx.AsyncClient, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    """A 1000-prompt job is running; a 20-prompt job from another team arrives.
    With fair scheduling the small job is served at once, not after the big one.
    Timings come from chunk completion timestamps in Postgres."""
    async with httpx.AsyncClient(base_url=MOCK_B_URL) as mock_b:
        await mock_b.post("/admin/behavior", json={"latency_ms": 50})
    heavy = await create_team_key(gateway)
    light = await create_team_key(gateway)

    heavy_job = await submit_batch(gateway, heavy, jsonl(1000, "h"), model="mock-b")
    for _ in range(600):  # let the heavy job get going first
        if (await batch_status(gateway, heavy, heavy_job["id"]))["chunks"]["done"] >= 3:
            break
        await asyncio.sleep(0.05)
    light_job = await submit_batch(gateway, light, jsonl(20, "l"), model="mock-b")
    await wait_for_batch(gateway, light, light_job["id"], timeout_s=60)
    await wait_for_batch(gateway, heavy, heavy_job["id"], timeout_s=180)

    row = await db.fetchrow(FAIRNESS_SQL, heavy_job["id"], light_job["id"])
    light_wait, heavy_total = float(row["light_wait_s"]), float(row["heavy_total_s"])
    at_submit, heavy_done = row["heavy_done_at_submit"], row["heavy_done_by_then"]
    print(
        f"\nfairness: light job (1 chunk) finished {light_wait:.2f}s after submission; "
        f"heavy chunks done: {at_submit}/50 at light submission, {heavy_done}/50 when light "
        f"finished; heavy job took {heavy_total:.2f}s"
    )
    assert heavy_done < 25  # the light job did not wait for half of the heavy job
    assert light_wait < heavy_total / 4

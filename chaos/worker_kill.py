"""Chaos: a batch worker is stopped abruptly (SIGKILL) while it holds a chunk."""

import asyncio
import sys

import asyncpg
import httpx

from chaos.common import (
    DATABASE_URL,
    GATEWAYS,
    MOCK_B,
    Checker,
    batch_file,
    docker,
    exactly_once,
    new_key,
    reset_providers,
    wait_batch,
)

LINES = 400
EXPECTED = [
    "The killed worker's chunk is not lost: its lease expires (20 s) and the reaper hands "
    "it to the surviving worker.",
    f"The {LINES}-line job completes with every line answered exactly once: {LINES} "
    f"results, {LINES} distinct ids, {LINES} ledger rows.",
]


async def run() -> bool:
    c = Checker("Worker killed mid-job", EXPECTED)
    async with httpx.AsyncClient(timeout=30) as client:
        await reset_providers(client)
        auth = await new_key(client)
        await client.post(f"{MOCK_B}/admin/behavior", json={"latency_ms": 100})
        container = None
        try:
            job = (
                await client.post(
                    f"{GATEWAYS[0]}/v1/batches?model=mock-b", content=batch_file(LINES),
                    headers=auth,
                )
            ).json()  # fmt: skip
            await wait_batch(client, auth, job["id"], min_done=2)

            conn = await asyncpg.connect(DATABASE_URL)
            try:
                victim = None
                for _ in range(100):
                    victim = await conn.fetchrow(
                        "SELECT idx, lease_owner FROM batch_chunks "
                        "WHERE job_id = $1::uuid AND status = 'leased' LIMIT 1",
                        job["id"],
                    )
                    if victim:
                        break
                    await asyncio.sleep(0.05)
                container = victim["lease_owner"].split("-")[0]
                await docker("kill", container)
                print(f"  ...  killed worker container {container} holding chunk {victim['idx']}")

                done = await wait_batch(client, auth, job["id"])
                attempts = await conn.fetchval(
                    "SELECT attempts FROM batch_chunks WHERE job_id = $1::uuid AND idx = $2",
                    job["id"],
                    victim["idx"],
                )
            finally:
                await conn.close()
            c.check(attempts >= 2, f"killed worker's chunk was taken over (attempts={attempts})")
            counts = await exactly_once(job["id"])
            c.check(
                done["items"]["ok"] == LINES
                and counts == {k: LINES for k in ("results", "distinct_ids", "ok", "ledger")},
                f"job: {done['items']['ok']}/{LINES} ok; rows {counts}",
            )
        finally:
            if container:
                await docker("start", container, check=False)
            await reset_providers(client)
    return c.finish()


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(run()) else 1)

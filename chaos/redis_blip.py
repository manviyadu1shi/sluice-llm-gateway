"""Chaos: Redis is killed for a few seconds while real-time and batch traffic run."""

import asyncio
import sys
from collections import Counter

import httpx

from chaos.common import (
    GATEWAYS,
    MOCK_A,
    MOCK_B,
    Checker,
    batch_file,
    chat,
    docker,
    exactly_once,
    new_key,
    reset_providers,
    wait_batch,
    wait_healthy,
)

OUTAGE_S = 5
BATCH_LINES = 300
EXPECTED = [
    "While Redis is down, chat requests still succeed: the quota limiter fails open "
    "(LIMITER_FAIL_MODE=open) and the cache is skipped.",
    "While Redis is down, /healthz on both gateways reports 503 (degraded).",
    "After Redis returns, both gateways report healthy again.",
    f"A {BATCH_LINES}-line batch job running across the outage completes, every line "
    "answered exactly once, with one ledger row per line.",
    "After Redis returns, quotas are enforced again: a team limited to 300 tokens/minute "
    "gets 429 when it sends three 200-token requests at once.",
]


async def run() -> bool:
    c = Checker(f"Redis killed for {OUTAGE_S} s", EXPECTED)
    async with httpx.AsyncClient(timeout=30) as client:
        await reset_providers(client)
        auth = await new_key(client)
        await client.post(f"{MOCK_B}/admin/behavior", json={"latency_ms": 100})
        job = (
            await client.post(
                f"{GATEWAYS[0]}/v1/batches?model=mock-b", content=batch_file(BATCH_LINES),
                headers=auth,
            )
        ).json()  # fmt: skip
        await wait_batch(client, auth, job["id"], min_done=1)

        await docker("compose", "kill", "redis")
        try:
            statuses, health = Counter(), set()
            for i in range(20):
                statuses[(await chat(client, GATEWAYS[i % 2], auth, f"blip {i}")).status_code] += 1
            for g in GATEWAYS:
                health.add((await client.get(f"{g}/healthz")).status_code)
            c.check(statuses == {200: 20}, f"chat during outage: {dict(statuses)}")
            c.check(health == {503}, f"/healthz during outage: {sorted(health)}")
            await asyncio.sleep(OUTAGE_S)
        finally:
            await docker("compose", "start", "redis")
        waited = await wait_healthy(client)
        c.check(True, f"both gateways healthy {waited:.1f} s after Redis restarted")

        done = await wait_batch(client, auth, job["id"])
        counts = await exactly_once(job["id"])
        c.check(
            done["items"]["ok"] == BATCH_LINES
            and counts == {k: BATCH_LINES for k in ("results", "distinct_ids", "ok", "ledger")},
            f"batch: {done['items']['ok']}/{BATCH_LINES} ok; rows {counts}",
        )

        await client.post(f"{MOCK_B}/admin/behavior", json={})
        await client.post(f"{MOCK_A}/admin/behavior", json={"latency_ms": 500})
        try:
            small = await new_key(client, tokens_per_minute=300)
            responses = await asyncio.gather(
                *(chat(client, GATEWAYS[0], small, "quota", max_tokens=200) for _ in range(3))
            )
            codes = sorted(r.status_code for r in responses)
            c.check(codes == [200, 429, 429], f"quota after recovery: {codes}")
        finally:
            await reset_providers(client)
    return c.finish()


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(run()) else 1)

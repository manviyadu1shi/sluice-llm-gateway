"""Chaos: a mock provider goes down completely (HTTP 503 on every call)."""

import asyncio
import sys
from collections import Counter

import httpx

from chaos.common import (
    GATEWAYS,
    MOCK_A,
    Checker,
    breaker_state,
    chat,
    new_key,
    reset_providers,
)

REQUESTS = 100
EXPECTED = [
    f"All {REQUESTS} requests for model mock-a still succeed, served by the backup mock-b.",
    "mock-a's circuit breaker opens on both gateway replicas.",
    "The breaker shields mock-a: it receives far fewer calls than the 3 attempts per "
    f"request ({REQUESTS * 3}) that retries alone would send.",
    "After mock-a recovers, the breaker lets a probe through after 20 s and traffic "
    "returns to mock-a.",
]


async def run() -> bool:
    c = Checker("Provider down", EXPECTED)
    async with httpx.AsyncClient(timeout=30) as client:
        await reset_providers(client)
        auth = await new_key(client)
        await client.post(f"{MOCK_A}/admin/behavior", json={"down": True})
        try:
            gate = asyncio.Semaphore(10)

            async def one(i: int) -> httpx.Response:
                async with gate:
                    return await chat(client, GATEWAYS[i % 2], auth, f"down {i}")

            responses = await asyncio.gather(*(one(i) for i in range(REQUESTS)))
            statuses = Counter(r.status_code for r in responses)
            providers = Counter(r.headers.get("X-Provider") for r in responses)
            c.check(statuses == {200: REQUESTS}, f"HTTP statuses: {dict(statuses)}")
            c.check(providers == {"mock-b": REQUESTS}, f"served by: {dict(providers)}")

            states = [await breaker_state(client, g, "mock-a") for g in GATEWAYS]
            c.check(states == ["open", "open"], f"mock-a breaker per gateway: {states}")
            calls = (await client.get(f"{MOCK_A}/admin/stats")).json()["requests"]
            c.check(calls < REQUESTS, f"mock-a received {calls} calls for {REQUESTS} requests")
        finally:
            await client.post(f"{MOCK_A}/admin/behavior", json={})

        print("  ...  mock-a healed; waiting 21 s for the breaker's open period to end")
        await asyncio.sleep(21)
        after = [await chat(client, g, auth, "recovered") for g in GATEWAYS for _ in range(2)]
        providers = [r.headers.get("X-Provider") for r in after]
        c.check(
            all(r.status_code == 200 for r in after) and providers == ["mock-a"] * 4,
            f"after recovery, served by: {providers}",
        )
        states = [await breaker_state(client, g, "mock-a") for g in GATEWAYS]
        c.check(states == ["closed", "closed"], f"mock-a breaker per gateway: {states}")
        await reset_providers(client)
    return c.finish()


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(run()) else 1)

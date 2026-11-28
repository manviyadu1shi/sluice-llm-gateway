"""Chaos: a mock provider rate-limits every call (HTTP 429)."""

import asyncio
import sys
from collections import Counter

import httpx

from chaos.common import GATEWAYS, MOCK_A, Checker, chat, new_key, reset_providers

REQUESTS = 100
EXPECTED = [
    "A 429 is not retried: the first request causes exactly one call to mock-a, then "
    "fails over to mock-b.",
    f"All {REQUESTS} requests succeed, served by mock-b.",
    "Each gateway's breaker opens after 5 rate-limited calls, so mock-a receives at most "
    f"10 calls in total for {REQUESTS} requests (sent one at a time, alternating gateways).",
]


async def run() -> bool:
    c = Checker("Provider returns 429", EXPECTED)
    async with httpx.AsyncClient(timeout=30) as client:
        await reset_providers(client)
        auth = await new_key(client)
        await client.post(f"{MOCK_A}/admin/behavior", json={"rate_limit_rate": 1.0})
        try:
            first = await chat(client, GATEWAYS[0], auth, "first")
            stats = (await client.get(f"{MOCK_A}/admin/stats")).json()
            c.check(
                first.status_code == 200 and first.headers["X-Provider"] == "mock-b",
                f"first request: HTTP {first.status_code}, served by "
                f"{first.headers.get('X-Provider')}",
            )
            c.check(stats["requests"] == 1, f"mock-a calls for that request: {stats['requests']}")

            responses = [first]
            for i in range(1, REQUESTS):
                responses.append(await chat(client, GATEWAYS[i % 2], auth, f"limited {i}"))
            statuses = Counter(r.status_code for r in responses)
            providers = Counter(r.headers.get("X-Provider") for r in responses)
            c.check(statuses == {200: REQUESTS}, f"HTTP statuses: {dict(statuses)}")
            c.check(providers == {"mock-b": REQUESTS}, f"served by: {dict(providers)}")
            stats = (await client.get(f"{MOCK_A}/admin/stats")).json()
            c.check(
                stats["requests"] <= 10 and set(stats["by_status"]) == {"429"},
                f"mock-a received {stats['requests']} calls in total, statuses "
                f"{stats['by_status']}",
            )
        finally:
            await reset_providers(client)
    return c.finish()


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(run()) else 1)

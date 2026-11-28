"""A tiny closed-loop load generator and the statistics the benchmark reports.

`run_requests` keeps `concurrency` requests in flight until `n` have completed,
timing each one on the client with a monotonic clock. Percentiles use the
nearest-rank method on the raw samples, with no interpolation and no bucketing.
"""

import asyncio
import math
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx


@dataclass(frozen=True)
class Sample:
    status: int  # 0 = no HTTP response (connection error or timeout)
    ms: float
    provider: str | None


def percentile(values: list[float], q: float) -> float:
    """Nearest-rank percentile of `values` (q between 0 and 100)."""
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(ordered)))
    return ordered[rank - 1]


async def run_requests(
    send: Callable[[int], Awaitable[httpx.Response]], n: int, concurrency: int
) -> tuple[list[Sample], float]:
    """Send n requests with `concurrency` in flight. Returns (samples, wall seconds)."""
    counter = iter(range(n))
    samples: list[Sample] = []

    async def worker() -> None:
        for i in counter:
            started = time.perf_counter()
            try:
                resp = await send(i)
                status, provider = resp.status_code, resp.headers.get("X-Provider")
            except httpx.HTTPError:
                status, provider = 0, None
            samples.append(Sample(status, (time.perf_counter() - started) * 1000, provider))

    wall_start = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(concurrency)))
    return samples, time.perf_counter() - wall_start


def summarize(samples: list[Sample], wall_s: float) -> dict:
    ms = [s.ms for s in samples]
    ok = [s for s in samples if s.status == 200]
    return {
        "requests": len(samples),
        "success_rate": len(ok) / len(samples) if samples else 0.0,
        "rps": len(samples) / wall_s if wall_s else 0.0,
        "wall_s": wall_s,
        "mean_ms": sum(ms) / len(ms),
        "p50_ms": percentile(ms, 50),
        "p95_ms": percentile(ms, 95),
        "p99_ms": percentile(ms, 99),
        "statuses": dict(Counter(s.status for s in samples)),
        "providers": dict(Counter(s.provider or "none" for s in ok)),
    }

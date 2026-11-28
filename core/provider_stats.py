"""Per-provider attempt statistics in Redis, for the dashboard's Providers page.

The ledger records one row per request with the provider that finally answered,
so a provider that failed and was skipped by fallback never shows up there. The
router therefore reports every single attempt here:

    sluice:pstats:<provider>:<unix minute>   hash: outcome -> count (expires in 2 h)
    sluice:plat:<provider>                   list: latest 500 attempt latencies in ms

Recording is fire-and-forget: a Redis problem must never slow down or fail a
request, so errors are swallowed.
"""

import asyncio
import logging
import time

from redis.asyncio import Redis

logger = logging.getLogger(__name__)

COUNTS_PREFIX = "sluice:pstats:"
LATENCY_PREFIX = "sluice:plat:"
COUNTS_TTL_S = 2 * 3600
LATENCY_SAMPLES = 500


class ProviderStats:
    def __init__(self, redis: Redis) -> None:
        self._redis = redis
        self._tasks: set[asyncio.Task[None]] = set()

    def record(self, provider: str, outcome: str, latency_ms: float) -> None:
        """Called by the router after each attempt. Never blocks, never raises."""
        task = asyncio.create_task(self._write(provider, outcome, latency_ms))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _write(self, provider: str, outcome: str, latency_ms: float) -> None:
        minute = int(time.time() // 60)
        counts_key = f"{COUNTS_PREFIX}{provider}:{minute}"
        try:
            async with self._redis.pipeline(transaction=False) as pipe:
                pipe.hincrby(counts_key, outcome, 1)
                pipe.expire(counts_key, COUNTS_TTL_S)
                if outcome != "breaker_open":  # skipped attempts have no latency
                    pipe.lpush(f"{LATENCY_PREFIX}{provider}", round(latency_ms, 1))
                    pipe.ltrim(f"{LATENCY_PREFIX}{provider}", 0, LATENCY_SAMPLES - 1)
                await pipe.execute()
        except Exception as exc:
            logger.debug("provider stats not recorded: %s", exc)

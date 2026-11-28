"""Worker process entry point: `python -m worker.main`.

One worker runs three loops:
  * the main loop: ask the fair scheduler for the next chunk, process it, repeat;
  * the reaper: every few seconds, requeue work abandoned by dead workers;
  * the breaker publisher: copy circuit breaker state to Redis for the dashboard.

The worker reuses the gateway's building blocks from core/: the same Router
(fallback chain, retries, circuit breakers), the same ledger writer and the same
monthly budget counter. Batch traffic therefore behaves exactly like real-time
traffic when a provider fails.

On SIGTERM (docker stop / compose restart) the chunk in progress is handed back
to the queue immediately rather than waiting for its lease to expire.
"""

import asyncio
import contextlib
import logging
import signal
import socket
import uuid

import httpx

from core.breaker import BreakerRegistry, publish_breakers
from core.db import create_pool, run_migrations
from core.limiter import TokenLimiter
from core.models_config import load_models
from core.provider_stats import ProviderStats
from core.redis_client import make_redis
from core.router import RetryPolicy, Router
from core.scheduler import FairScheduler
from worker.processor import ChunkProcessor
from worker.reaper import Reaper
from worker.settings import WorkerSettings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("worker")

IDLE_POLL_S = 0.2


async def work_loop(scheduler: FairScheduler, processor: ChunkProcessor, consumer: str) -> None:
    while True:
        try:
            picked = await scheduler.pick(consumer)
            if picked is None:
                await asyncio.sleep(IDLE_POLL_S)
                continue
            await processor.handle(picked)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("worker loop error; continuing")
            await asyncio.sleep(1)


async def reaper_loop(reaper: Reaper, interval_s: float) -> None:
    while True:
        try:
            await reaper.run_once()
        except Exception:
            logger.exception("reaper error; continuing")
        await asyncio.sleep(interval_s)


async def main() -> None:
    settings = WorkerSettings.from_env()
    # A new name per process start: a restarted container must not believe it
    # still owns leases or pending messages from its previous life.
    consumer = f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"

    pool = await create_pool(settings.database_url)
    await run_migrations(pool, settings.migrations_dir)
    redis = make_redis(settings.redis_url)
    http = httpx.AsyncClient(
        timeout=httpx.Timeout(settings.total_timeout_s, connect=settings.connect_timeout_s)
    )
    models = load_models(settings.models_config)
    breakers = BreakerRegistry()
    for model in models.values():
        breakers.get(model.provider)
    router = Router(
        models,
        http,
        breakers,
        RetryPolicy(max_retries=settings.max_retries, attempt_timeout_s=settings.total_timeout_s),
        on_attempt=ProviderStats(redis).record,
    )
    scheduler = FairScheduler(redis, settings.scheduler_mode)
    processor = ChunkProcessor(
        pool,
        router,
        scheduler,
        TokenLimiter(redis),
        consumer,
        settings.lease_s,
        settings.item_concurrency,
        settings.default_max_tokens,
    )
    reaper = Reaper(pool, redis, scheduler, consumer, settings.lease_s)

    tasks = [
        asyncio.create_task(work_loop(scheduler, processor, consumer)),
        asyncio.create_task(reaper_loop(reaper, settings.reaper_interval_s)),
        asyncio.create_task(publish_breakers(redis, breakers, f"worker-{consumer}")),
    ]
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    logger.info("worker %s ready (scheduler=%s)", consumer, settings.scheduler_mode)

    await stop.wait()
    logger.info("worker %s shutting down", consumer)
    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await task
    await http.aclose()
    await redis.aclose()
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())

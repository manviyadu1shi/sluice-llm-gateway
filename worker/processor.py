"""Process one chunk: lease it, run each line through the router, record results.

Line outcomes:
  * success                 -> result 'ok' + ledger row
  * provider rejects (4xx)  -> result 'error' straight away; retrying cannot help
  * every provider failed   -> transient: the chunk is retried

Chunk outcomes:
  * no transient failures   -> chunk 'done'
  * transient failures      -> wait (exponential backoff, full jitter) and retry
                               the lines that still have no result, up to 3 retries
  * still failing           -> chunk 'failed' (dead letter); its unfinished lines
                               get error results and the rest of the job carries on

Lines that already have a result are skipped, so a retry or a second worker
re-running the chunk only redoes the missing lines. The ledger request id is
`batch-<job>-<custom_id>`, unique per line, so a line can never be billed twice;
the result and its ledger row are committed together, so it is never billed zero times.
"""

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import asyncpg

from core import batch_store as store
from core.ledger import UsageEvent
from core.limiter import TokenLimiter
from core.models_config import ModelConfig
from core.pricing import cost_usd
from core.router import AllProvidersFailed, ProviderClientError, Router
from core.scheduler import FairScheduler, Picked
from core.tokens import completion_usage

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 4  # the first try plus 3 retries
RETRY_BASE_S = 1.0
RETRY_CAP_S = 8.0


@dataclass
class _Pass:
    tokens: int = 0
    transient: list[str] = field(default_factory=list)
    lost_lease: bool = False


class ChunkProcessor:
    def __init__(
        self,
        pool: asyncpg.Pool,
        router: Router,
        scheduler: FairScheduler,
        limiter: TokenLimiter,
        owner: str,
        lease_s: float,
        item_concurrency: int = 4,
        default_max_tokens: int = 256,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.pool = pool
        self.router = router
        self.scheduler = scheduler
        self.limiter = limiter
        self.owner = owner
        self.lease_s = lease_s
        self.item_concurrency = item_concurrency
        self.default_max_tokens = default_max_tokens
        self._sleep = sleep

    async def handle(self, picked: Picked) -> None:
        chunk = await store.lease(self.pool, picked.job_id, picked.idx, self.owner, self.lease_s)
        if chunk is None:
            # Already finished, or a live worker holds it (a duplicate delivery).
            await self.scheduler.ack(picked.team_id, picked.entry_id)
            return

        # The scheduler counter is charged with the tokens actually served, once
        # the chunk ends. (Charging an up-front estimate was tried and rejected:
        # inflated counters made a newly arrived team wait extra rounds.)
        used = {"tokens": 0}
        try:
            await self._run(chunk, used)
        except asyncio.CancelledError:
            # Shutting down: hand the chunk back now instead of waiting for the lease.
            await self._hand_back(picked, chunk)
            raise  # always, so the worker really stops
        finally:
            await self._charge(chunk, used["tokens"])
        await self.scheduler.ack(picked.team_id, picked.entry_id)

    async def _charge(self, chunk: store.LeasedChunk, tokens: int) -> None:
        try:
            await asyncio.shield(self.scheduler.charge(chunk.team_id, tokens, chunk.weight))
        except Exception as exc:
            logger.warning("could not update fair-share counter (%s)", exc)

    async def _hand_back(self, picked: Picked, chunk: store.LeasedChunk) -> None:
        """Best effort. If it fails (say Postgres is stopping too), nothing is lost:
        the lease expires and the reaper requeues the chunk."""
        try:
            await asyncio.shield(store.release(self.pool, chunk, self.owner))
            await asyncio.shield(self.scheduler.requeue(picked))
            logger.info("handed back chunk %s/%d on shutdown", chunk.job_id, chunk.idx)
        except Exception as exc:
            logger.warning(
                "could not hand back chunk %s/%d (%s); the reaper will requeue it",
                chunk.job_id,
                chunk.idx,
                exc,
            )

    async def _run(self, chunk: store.LeasedChunk, used: dict[str, int]) -> None:
        if chunk.attempts > MAX_ATTEMPTS:
            # Earlier holders crashed mid-attempt too often: a poison chunk.
            reason = chunk.last_error or "worker lost the chunk repeatedly"
            await store.dead_letter(self.pool, chunk, self.owner, f"gave up: {reason}")
            return
        while True:
            month_used = await self.limiter.monthly_used(chunk.team_id)
            if month_used is not None and month_used >= chunk.monthly_budget:
                await store.dead_letter(
                    self.pool, chunk, self.owner, "monthly token budget exhausted"
                )
                return

            result = await self._process_lines(chunk)
            used["tokens"] += result.tokens
            if result.lost_lease:
                logger.warning("lost lease on %s/%d; leaving it", chunk.job_id, chunk.idx)
                return
            if not result.transient:
                summary = {"tokens": used["tokens"], "attempts": chunk.attempts}
                await store.complete(self.pool, chunk, self.owner, summary)
                return

            error = result.transient[0]
            if chunk.attempts >= MAX_ATTEMPTS:
                msg = f"failed after {chunk.attempts} attempts: {error}"
                await store.dead_letter(self.pool, chunk, self.owner, msg)
                logger.warning("dead-lettered chunk %s/%d: %s", chunk.job_id, chunk.idx, error)
                return
            ceiling = min(RETRY_CAP_S, RETRY_BASE_S * 2 ** (chunk.attempts - 1))
            delay = random.random() * ceiling
            logger.info(
                "chunk %s/%d attempt %d failed (%s); retry in %.1fs",
                chunk.job_id,
                chunk.idx,
                chunk.attempts,
                error,
                delay,
            )
            await self._sleep(delay)
            if not await store.retry_lease(self.pool, chunk, self.owner, self.lease_s, error):
                return

    async def _process_lines(self, chunk: store.LeasedChunk) -> _Pass:
        ids = [i["custom_id"] for i in chunk.items]
        done = await store.finished_ids(self.pool, chunk.job_id, ids)
        todo = [i for i in chunk.items if i["custom_id"] not in done]
        result = _Pass()
        gate = asyncio.Semaphore(self.item_concurrency)

        async def one(item: dict[str, Any]) -> None:
            async with gate:
                if result.lost_lease:
                    return
                error = await self._process_line(chunk, item, result)
                if error:
                    result.transient.append(error)
                if not await store.renew(self.pool, chunk, self.owner, self.lease_s):
                    result.lost_lease = True

        await asyncio.gather(*(one(item) for item in todo))
        return result

    async def _process_line(
        self, chunk: store.LeasedChunk, item: dict[str, Any], result: _Pass
    ) -> str | None:
        """Run one line. Returns an error message only for transient failures."""
        body = {**item["body"], "model": item["model"]}
        body.setdefault("max_tokens", self.default_max_tokens)
        messages = body["messages"]
        started = time.monotonic()
        try:
            completion = await self.router.complete(item["model"], body)
        except ProviderClientError as exc:
            event = self._usage_event(chunk, item, "error", exc.model.provider, 0, 0, started)
            await store.save_result(
                self.pool,
                chunk,
                item,
                "error",
                exc.model.provider,
                error=str(exc.body)[:500],
                event=event,
            )
            return None
        except AllProvidersFailed as exc:
            return str(exc)

        prompt, completion_tokens = completion_usage(completion.data, messages)
        model = completion.model
        event = self._usage_event(
            chunk, item, "ok", model.provider, prompt, completion_tokens, started, model
        )
        await store.save_result(
            self.pool,
            chunk,
            item,
            "ok",
            model.provider,
            completion.data,
            prompt_tokens=prompt,
            completion_tokens=completion_tokens,
            event=event,
        )
        await self.limiter.add_monthly(chunk.team_id, prompt + completion_tokens)
        result.tokens += prompt + completion_tokens
        return None

    def _usage_event(
        self,
        chunk: store.LeasedChunk,
        item: dict[str, Any],
        status: str,
        provider: str,
        prompt: int,
        completion: int,
        started: float,
        model: ModelConfig | None = None,
    ) -> UsageEvent:
        return UsageEvent(
            team_id=chunk.team_id,
            key_id=chunk.key_id,
            request_id=f"batch-{chunk.job_id}-{item['custom_id']}",
            model=item["model"],
            provider=provider,
            status=status,
            cache_hit=False,
            prompt_tokens=prompt,
            completion_tokens=completion,
            cost_usd=cost_usd(model, prompt, completion) if model else Decimal(0),
            latency_ms=int((time.monotonic() - started) * 1000),
        )

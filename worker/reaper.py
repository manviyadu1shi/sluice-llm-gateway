"""The reaper: puts abandoned work back in the queue. Every worker runs one.

Two kinds of abandoned work:

1. A stream message delivered to a worker that died. It sits in the consumer
   group's pending list forever. XAUTOCLAIM finds entries idle longer than a
   lease. For each, Postgres decides: chunk finished -> just acknowledge it;
   lease still live (a slow but healthy worker) -> leave it; otherwise -> put a
   fresh message at the back of the team's stream.

2. A chunk that is unfinished in Postgres but has no message at all, because
   Redis lost data or the gateway died between saving a job and queueing it. If
   a team has nothing queued and nothing in flight but Postgres still has open
   chunks for it, they are queued again.

Requeueing too eagerly is harmless: a duplicate message finds the chunk leased
or done and is dropped. Requeueing too rarely only delays work. Postgres is
always the truth.
"""

import logging

import asyncpg
from redis.asyncio import Redis

from core import batch_store as store
from core.scheduler import GROUP, FairScheduler, Picked, stream_key

logger = logging.getLogger(__name__)


def _s(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value


class Reaper:
    def __init__(
        self,
        pool: asyncpg.Pool,
        redis: Redis,
        scheduler: FairScheduler,
        consumer: str,
        lease_s: float,
    ) -> None:
        self.pool = pool
        self.redis = redis
        self.scheduler = scheduler
        self.consumer = consumer
        self.lease_s = lease_s

    async def run_once(self) -> dict[str, int]:
        stats = {"requeued": 0, "acked": 0, "redispatched": 0}
        for team in await self.scheduler.teams():
            await self._reclaim_stale(team, stats)
        await self._redispatch_orphans(stats)
        if any(stats.values()):
            logger.info("reaper: %s", stats)
        return stats

    async def _reclaim_stale(self, team: str, stats: dict[str, int]) -> None:
        start = "0-0"
        while True:
            res = await self.redis.xautoclaim(
                stream_key(team),
                GROUP,
                self.consumer,
                min_idle_time=int(self.lease_s * 1000),
                start_id=start,
                count=100,
            )
            next_start, entries = _s(res[0]), res[1]
            for entry_id, fields in entries:
                data = {_s(k): _s(v) for k, v in fields.items()}
                picked = Picked(team, _s(entry_id), data["job_id"], int(data["idx"]))
                state = await store.chunk_state(self.pool, picked.job_id, picked.idx)
                if state is None or state[0] in ("done", "failed"):
                    await self.scheduler.ack(team, picked.entry_id)
                    stats["acked"] += 1
                elif state[1]:
                    continue  # a live worker still holds the lease; it will acknowledge
                else:
                    await self.scheduler.requeue(picked)
                    stats["requeued"] += 1
            if next_start == "0-0":
                return
            start = next_start

    async def _redispatch_orphans(self, stats: dict[str, int]) -> None:
        candidates = await store.orphan_candidates(self.pool)
        if not candidates:
            return
        queued = await self.scheduler.queued()
        for team, refs in candidates.items():
            if queued.get(team, 0) > 0 or await self.scheduler.in_flight(team) > 0:
                continue  # its messages exist; they will reach these chunks
            await self.scheduler.enqueue(team, refs, lift=True)
            stats["redispatched"] += len(refs)

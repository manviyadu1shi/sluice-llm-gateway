"""The usage ledger: one row in `usage_events` per chat request.

Writes happen in a background task so the client does not wait for Postgres.
Each write is retried with exponential backoff. Because `request_id` is UNIQUE
and the insert uses ON CONFLICT DO NOTHING, a retry after a write that actually
succeeded (for example, the connection dropped before the reply arrived) cannot
create a duplicate. If every attempt fails the full event is logged at ERROR
level so it is never silently lost.
"""

import asyncio
import json
import logging
from dataclasses import asdict, dataclass
from decimal import Decimal
from typing import Any, Protocol

logger = logging.getLogger(__name__)

INSERT_SQL = """
INSERT INTO usage_events (
    team_id, key_id, request_id, model, provider, status, cache_hit,
    prompt_tokens, completion_tokens, cost_usd, latency_ms
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (request_id) DO NOTHING
"""


class Executor(Protocol):
    async def execute(self, query: str, *args: Any) -> str: ...


@dataclass(frozen=True)
class UsageEvent:
    team_id: str
    key_id: str | None
    request_id: str
    model: str
    provider: str | None
    status: str  # "ok" or "error"
    cache_hit: bool
    prompt_tokens: int
    completion_tokens: int
    cost_usd: Decimal
    latency_ms: int


def event_args(event: UsageEvent) -> tuple[Any, ...]:
    """Parameters for INSERT_SQL, in order. Also used by batch workers, which insert
    the ledger row in the same transaction as the batch result."""
    return (
        event.team_id,
        event.key_id,
        event.request_id,
        event.model,
        event.provider,
        event.status,
        event.cache_hit,
        event.prompt_tokens,
        event.completion_tokens,
        event.cost_usd,
        event.latency_ms,
    )


async def write_event(
    db: Executor, event: UsageEvent, attempts: int = 5, base_delay: float = 0.2
) -> bool:
    """Insert one event, retrying on failure. Returns True if it was written."""
    for attempt in range(1, attempts + 1):
        try:
            await db.execute(INSERT_SQL, *event_args(event))
            return True
        except Exception as exc:  # any DB or network error is worth a retry
            if attempt == attempts:
                logger.error(
                    "ledger write failed after %d attempts (%s); lost event: %s",
                    attempts,
                    exc,
                    json.dumps(asdict(event), default=str),
                )
                return False
            delay = base_delay * 2 ** (attempt - 1)
            logger.warning(
                "ledger write attempt %d failed (%s); retry in %.2fs", attempt, exc, delay
            )
            await asyncio.sleep(delay)
    return False


class Ledger:
    """Fire-and-forget writer that keeps track of in-flight writes for clean shutdown."""

    def __init__(self, db: Executor) -> None:
        self._db = db
        self._tasks: set[asyncio.Task[bool]] = set()

    def record(self, event: UsageEvent) -> None:
        task = asyncio.create_task(write_event(self._db, event))
        self._tasks.add(task)  # keep a reference so the task is not garbage collected
        task.add_done_callback(self._tasks.discard)

    async def drain(self) -> None:
        """Wait for pending writes (called on shutdown)."""
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

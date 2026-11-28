"""Token-aware quotas: a per-team token bucket in Redis, plus a monthly budget.

Reserve, then reconcile:
  1. Before calling a model, reserve an estimate: prompt tokens (about chars / 4)
     plus max_tokens. The model cannot produce more than max_tokens, so the
     estimate is an upper bound and the team can never overspend.
  2. After the answer, reconcile with the real usage. The unused part of the
     reservation flows back into the bucket (and the monthly counter).

Each step is one Lua script, and Redis runs a script atomically, so any number of
gateway replicas can share one bucket without races. The script reads the clock
with Redis TIME, so clock skew between replicas does not matter.

The bucket holds up to `tokens_per_minute` tokens and refills at
tokens_per_minute / 60 per second. If Redis is unreachable the limiter fails OPEN
by default (requests pass, a warning is logged). LIMITER_FAIL_MODE=closed rejects
instead.
"""

import logging
import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

BUCKET_TTL_S = 120  # an idle bucket refills fully in 60 s, so its key can expire
MONTH_TTL_S = 40 * 24 * 3600

# KEYS[1] bucket hash, KEYS[2] monthly counter
# ARGV[1] capacity (tokens per minute), ARGV[2] cost, ARGV[3] monthly budget
# Returns {status, tokens_left, retry_after_s}; status 1 = ok, 0 = bucket empty,
# 2 = monthly budget exhausted.
RESERVE_LUA = """
local capacity = tonumber(ARGV[1])
local cost = tonumber(ARGV[2])
local budget = tonumber(ARGV[3])
local rate = capacity / 60
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local saved = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = saved[1] and tonumber(saved[1]) or capacity
local ts = saved[2] and tonumber(saved[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)

local used = tonumber(redis.call('GET', KEYS[2]) or '0')
local status = 1
local retry_after = 0
if used + cost > budget then
  status = 2
elseif tokens < cost then
  status = 0
  retry_after = (cost - tokens) / rate
else
  tokens = tokens - cost
  redis.call('INCRBY', KEYS[2], cost)
  redis.call('EXPIRE', KEYS[2], ARGV[4])
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('EXPIRE', KEYS[1], ARGV[5])
return {status, tostring(tokens), tostring(retry_after)}
"""

# KEYS as above. ARGV[1] capacity, ARGV[2] delta = reserved - actual (positive refunds).
# The bucket may go negative (a debt repaid by refill) but never below -capacity.
RECONCILE_LUA = """
local capacity = tonumber(ARGV[1])
local delta = tonumber(ARGV[2])
local rate = capacity / 60
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local saved = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = saved[1] and tonumber(saved[1]) or capacity
local ts = saved[2] and tonumber(saved[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)
tokens = math.max(-capacity, math.min(capacity, tokens + delta))
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('EXPIRE', KEYS[1], ARGV[3])
if redis.call('EXISTS', KEYS[2]) == 1 then
  redis.call('INCRBY', KEYS[2], -delta)
end
return tostring(tokens)
"""


class LimiterUnavailable(Exception):
    """Redis is down and LIMITER_FAIL_MODE is 'closed'."""


@dataclass(frozen=True)
class Reservation:
    allowed: bool
    reason: str  # "ok", "rate_limited", "monthly_budget", "too_large", "fail_open"
    team_id: str
    tokens_per_minute: int
    reserved: int
    retry_after_s: float = 0.0
    month_key: str = ""

    @property
    def enforced(self) -> bool:
        return self.allowed and self.reason == "ok"


def bucket_key(team_id: str) -> str:
    return f"sluice:bucket:{team_id}"


def month_key(team_id: str, now: datetime) -> str:
    return f"sluice:month:{team_id}:{now:%Y%m}"


def seconds_until_next_month(now: datetime) -> float:
    year, month = (now.year + 1, 1) if now.month == 12 else (now.year, now.month + 1)
    return (datetime(year, month, 1, tzinfo=UTC) - now).total_seconds()


class TokenLimiter:
    def __init__(
        self,
        redis: Redis,
        fail_mode: str = "open",
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if fail_mode not in ("open", "closed"):
            raise ValueError("fail_mode must be 'open' or 'closed'")
        self.fail_mode = fail_mode
        self._now = now
        self._redis = redis
        self._reserve = redis.register_script(RESERVE_LUA)
        self._reconcile = redis.register_script(RECONCILE_LUA)

    async def reserve(
        self, team_id: str, tokens_per_minute: int, monthly_budget: int, cost: int
    ) -> Reservation:
        base = {"team_id": team_id, "tokens_per_minute": tokens_per_minute, "reserved": cost}
        if cost > tokens_per_minute:
            # Could never fit in the bucket, however long the client waits.
            return Reservation(allowed=False, reason="too_large", **base)

        now = self._now()
        mkey = month_key(team_id, now)
        try:
            status, _tokens, retry = await self._reserve(
                keys=[bucket_key(team_id), mkey],
                args=[tokens_per_minute, cost, monthly_budget, MONTH_TTL_S, BUCKET_TTL_S],
            )
        except (RedisError, OSError) as exc:
            if self.fail_mode == "closed":
                raise LimiterUnavailable(str(exc)) from exc
            logger.warning("limiter: Redis unavailable (%s); failing open", exc)
            return Reservation(allowed=True, reason="fail_open", **base)

        if status == 2:
            wait = seconds_until_next_month(now)
            return Reservation(False, "monthly_budget", retry_after_s=wait, month_key=mkey, **base)
        if status == 0:
            return Reservation(False, "rate_limited", retry_after_s=float(retry), **base)
        return Reservation(True, "ok", month_key=mkey, **base)

    async def reconcile(self, reservation: Reservation, actual_tokens: int) -> None:
        """Give back (or charge) the difference between reserved and actual tokens."""
        if not reservation.enforced:
            return
        delta = reservation.reserved - actual_tokens
        if delta == 0:
            return
        try:
            await self._reconcile(
                keys=[bucket_key(reservation.team_id), reservation.month_key],
                args=[reservation.tokens_per_minute, delta, BUCKET_TTL_S],
            )
        except (RedisError, OSError) as exc:
            logger.warning("limiter: reconcile failed for %s (%s)", reservation.team_id, exc)

    # Batch work does not use the per-minute bucket (see DECISIONS.md) but does
    # count against the same monthly budget, through these two helpers.

    async def monthly_used(self, team_id: str) -> int | None:
        """Tokens used this month, or None if Redis is unavailable."""
        try:
            raw = await self._redis.get(month_key(team_id, self._now()))
        except (RedisError, OSError) as exc:
            logger.warning("limiter: cannot read monthly usage (%s)", exc)
            return None
        return int(raw or 0)

    async def add_monthly(self, team_id: str, tokens: int) -> None:
        if tokens <= 0:
            return
        key = month_key(team_id, self._now())
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.incrby(key, tokens)
                pipe.expire(key, MONTH_TTL_S)
                await pipe.execute()
        except (RedisError, OSError) as exc:
            logger.warning("limiter: cannot record monthly usage (%s)", exc)


def retry_after_header(seconds: float) -> str:
    return str(max(1, math.ceil(seconds)))

"""Circuit breaker per provider: stop calling a provider that keeps failing.

Three states:
    CLOSED     normal. Failures are counted in a sliding window.
    OPEN       after `failure_threshold` failures within `window_s` seconds. Every
               call is refused (skipped instantly) for `open_s` seconds.
    HALF_OPEN  after the open period, exactly one probe call is let through.
               Success closes the breaker; failure opens it again.

Breakers live in memory, one set per gateway or worker process. Each process
learns about a dead provider on its own, which costs at most a few failed calls.
The clock is injectable so the state machine can be tested without sleeping.
"""

import asyncio
import json
import logging
import time
from collections import deque
from collections.abc import Callable
from enum import StrEnum
from typing import Any

logger = logging.getLogger(__name__)


class State(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        window_s: float = 30.0,
        open_s: float = 20.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.window_s = window_s
        self.open_s = open_s
        self._clock = clock
        self._state = State.CLOSED
        self._failures: deque[float] = deque()
        self._opened_at = 0.0
        self._probe_started: float | None = None

    @property
    def state(self) -> State:
        return self._state

    def allow(self) -> bool:
        """May a call go to this provider right now?"""
        now = self._clock()
        if self._state is State.OPEN:
            if now - self._opened_at < self.open_s:
                return False
            self._transition(State.HALF_OPEN)
            self._probe_started = None
        if self._state is State.HALF_OPEN:
            # One probe at a time. If a probe never reports back (for example the
            # caller was cancelled), allow a new one after another open period.
            if self._probe_started is not None and now - self._probe_started < self.open_s:
                return False
            self._probe_started = now
        return True

    def record_success(self) -> None:
        if self._state is State.HALF_OPEN:
            self._failures.clear()
            self._probe_started = None
            self._transition(State.CLOSED)

    def record_failure(self) -> None:
        now = self._clock()
        if self._state is State.HALF_OPEN:
            self._open(now)
            return
        if self._state is State.OPEN:
            return  # a late result from a call that started before the breaker opened
        self._failures.append(now)
        while self._failures and now - self._failures[0] > self.window_s:
            self._failures.popleft()
        if len(self._failures) >= self.failure_threshold:
            self._open(now)

    def reset(self) -> None:
        self._failures.clear()
        self._probe_started = None
        self._transition(State.CLOSED)

    def snapshot(self) -> dict[str, Any]:
        now = self._clock()
        recent = sum(1 for t in self._failures if now - t <= self.window_s)
        retry_in = 0.0
        state = self._state
        if state is State.OPEN:
            retry_in = max(0.0, self.open_s - (now - self._opened_at))
            if retry_in == 0.0:
                state = State.HALF_OPEN  # the next call will be the probe
        return {
            "state": state.value,
            "recent_failures": recent,
            "seconds_until_probe": round(retry_in, 1),
        }

    def _open(self, now: float) -> None:
        self._opened_at = now
        self._failures.clear()
        self._probe_started = None
        self._transition(State.OPEN)

    def _transition(self, new: State) -> None:
        if new is not self._state:
            logger.warning("breaker %s: %s -> %s", self.name, self._state.value, new.value)
            self._state = new


class BreakerRegistry:
    """One breaker per provider name, created on first use."""

    def __init__(self, **breaker_kwargs: Any) -> None:
        self._kwargs = breaker_kwargs
        self._breakers: dict[str, CircuitBreaker] = {}

    def get(self, name: str) -> CircuitBreaker:
        if name not in self._breakers:
            self._breakers[name] = CircuitBreaker(name, **self._kwargs)
        return self._breakers[name]

    def snapshot(self) -> dict[str, dict[str, Any]]:
        return {name: b.snapshot() for name, b in sorted(self._breakers.items())}

    def reset(self) -> None:
        for breaker in self._breakers.values():
            breaker.reset()


async def publish_breakers(
    redis: Any, registry: BreakerRegistry, instance: str, every_s: float = 2.0, ttl_s: int = 10
) -> None:
    """Copy this process's breaker states to Redis forever, for the dashboard.

    Key `sluice:breakers:<instance>` expires after `ttl_s`, so a dead process
    disappears from the dashboard on its own.
    """
    key = f"sluice:breakers:{instance}"
    while True:
        snapshot = {"instance": instance, "at": time.time(), **registry.snapshot()}
        try:
            await redis.set(key, json.dumps(snapshot), ex=ttl_s)
        except Exception as exc:  # dashboards are best effort
            logger.debug("could not publish breaker state: %s", exc)
        await asyncio.sleep(every_s)

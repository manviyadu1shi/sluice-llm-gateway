"""Ledger retries: transient failures are retried, permanent ones are logged."""

import logging
from decimal import Decimal
from typing import Any

import pytest

from core.ledger import Ledger, UsageEvent, write_event


def make_event(request_id: str = "req-1") -> UsageEvent:
    return UsageEvent(
        team_id="t",
        key_id="k",
        request_id=request_id,
        model="mock-a",
        provider="mock-a",
        status="ok",
        cache_hit=False,
        prompt_tokens=10,
        completion_tokens=5,
        cost_usd=Decimal("0.00001"),
        latency_ms=12,
    )


class FlakyDB:
    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.calls: list[tuple[Any, ...]] = []

    async def execute(self, query: str, *args: Any) -> str:
        self.calls.append(args)
        if len(self.calls) <= self.failures:
            raise ConnectionError("db unavailable")
        return "INSERT 0 1"


async def test_write_succeeds_after_transient_failures() -> None:
    db = FlakyDB(failures=2)
    assert await write_event(db, make_event(), attempts=5, base_delay=0) is True
    assert len(db.calls) == 3
    assert db.calls[-1][2] == "req-1"  # request_id is the third parameter


async def test_permanent_failure_is_logged_with_the_event(caplog: pytest.LogCaptureFixture) -> None:
    db = FlakyDB(failures=99)
    with caplog.at_level(logging.ERROR):
        assert await write_event(db, make_event("lost-1"), attempts=3, base_delay=0) is False
    assert len(db.calls) == 3
    assert "lost-1" in caplog.text


async def test_ledger_record_and_drain() -> None:
    db = FlakyDB(failures=0)
    ledger = Ledger(db)
    for i in range(5):
        ledger.record(make_event(f"r{i}"))
    await ledger.drain()
    assert sorted(c[2] for c in db.calls) == [f"r{i}" for i in range(5)]

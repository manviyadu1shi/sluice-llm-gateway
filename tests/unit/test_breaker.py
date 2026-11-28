"""Circuit breaker state transitions, driven by a fake clock."""

from core.breaker import BreakerRegistry, CircuitBreaker, State


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make() -> tuple[CircuitBreaker, FakeClock]:
    clock = FakeClock()
    return CircuitBreaker("p", failure_threshold=5, window_s=30, open_s=20, clock=clock), clock


def fail(breaker: CircuitBreaker, times: int) -> None:
    for _ in range(times):
        assert breaker.allow()
        breaker.record_failure()


def test_starts_closed_and_allows() -> None:
    breaker, _ = make()
    assert breaker.state is State.CLOSED
    assert breaker.allow()


def test_opens_after_five_failures_within_window() -> None:
    breaker, _ = make()
    fail(breaker, 4)
    assert breaker.state is State.CLOSED
    fail(breaker, 1)
    assert breaker.state is State.OPEN
    assert not breaker.allow()


def test_old_failures_fall_out_of_the_window() -> None:
    breaker, clock = make()
    fail(breaker, 4)
    clock.advance(31)
    fail(breaker, 4)
    assert breaker.state is State.CLOSED


def test_open_rejects_until_open_period_passes_then_half_opens() -> None:
    breaker, clock = make()
    fail(breaker, 5)
    clock.advance(19.9)
    assert not breaker.allow()
    clock.advance(0.2)
    assert breaker.allow()  # the probe
    assert breaker.state is State.HALF_OPEN


def test_half_open_allows_only_one_probe() -> None:
    breaker, clock = make()
    fail(breaker, 5)
    clock.advance(20)
    assert breaker.allow()
    assert not breaker.allow()
    assert not breaker.allow()


def test_probe_success_closes() -> None:
    breaker, clock = make()
    fail(breaker, 5)
    clock.advance(20)
    assert breaker.allow()
    breaker.record_success()
    assert breaker.state is State.CLOSED
    assert breaker.allow()
    fail(breaker, 4)  # the failure count started fresh
    assert breaker.state is State.CLOSED


def test_probe_failure_reopens_for_a_full_period() -> None:
    breaker, clock = make()
    fail(breaker, 5)
    clock.advance(20)
    assert breaker.allow()
    breaker.record_failure()
    assert breaker.state is State.OPEN
    clock.advance(19)
    assert not breaker.allow()
    clock.advance(1)
    assert breaker.allow()


def test_lost_probe_does_not_wedge_half_open() -> None:
    breaker, clock = make()
    fail(breaker, 5)
    clock.advance(20)
    assert breaker.allow()  # probe never reports back
    clock.advance(20)
    assert breaker.allow()  # a new probe is allowed


def test_success_while_closed_does_not_reset_window() -> None:
    breaker, _ = make()
    fail(breaker, 4)
    breaker.record_success()
    fail(breaker, 1)
    assert breaker.state is State.OPEN


def test_snapshot_and_registry() -> None:
    registry = BreakerRegistry(failure_threshold=1)
    registry.get("a").record_failure()
    snap = registry.snapshot()
    assert snap["a"]["state"] == "open"
    assert snap["a"]["seconds_until_probe"] > 0
    registry.reset()
    assert registry.snapshot()["a"]["state"] == "closed"


def test_snapshot_reports_half_open_once_the_open_period_has_passed() -> None:
    breaker, clock = make()
    fail(breaker, 5)
    assert breaker.snapshot()["state"] == "open"
    clock.advance(20)
    assert breaker.snapshot()["state"] == "half_open"  # before any call arrives

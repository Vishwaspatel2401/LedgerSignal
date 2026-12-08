"""Circuit breaker state machine, with a fake clock (no sleeping)."""
from intelligence.circuit_breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def breaker(clock, **kw):
    return CircuitBreaker(failure_threshold=3, cooldown_seconds=10, max_cooldown_seconds=40, clock=clock, **kw)


def fail(b, n):
    for _ in range(n):
        assert b.allow()
        b.record_failure()


def test_opens_after_threshold_failures_in_a_row():
    b = breaker(Clock())
    fail(b, 2)
    assert b.state == CLOSED
    fail(b, 1)
    assert b.state == OPEN
    assert not b.allow()


def test_a_success_resets_the_count():
    b = breaker(Clock())
    fail(b, 2)
    assert b.allow()
    b.record_success()
    fail(b, 2)
    assert b.state == CLOSED


def test_after_cooldown_exactly_one_trial_goes_through():
    clock = Clock()
    b = breaker(clock)
    fail(b, 3)
    clock.now += 9.9
    assert not b.allow()
    assert b.seconds_until_trial() > 0
    clock.now += 0.1
    assert b.allow()          # the trial
    assert b.state == HALF_OPEN
    assert not b.allow()      # nobody else while it's in flight


def test_successful_trial_closes():
    clock = Clock()
    b = breaker(clock)
    fail(b, 3)
    clock.now += 10
    assert b.allow()
    b.record_success()
    assert b.state == CLOSED
    assert b.allow() and b.allow()


def test_failed_trial_reopens_with_doubled_cooldown_up_to_the_cap():
    clock = Clock()
    b = breaker(clock)
    fail(b, 3)
    for expected in (20, 40, 40):  # 10 doubled, doubled again, then capped at 40
        clock.now += b.seconds_until_trial()
        assert b.allow()
        b.record_failure()
        assert b.state == OPEN
        assert b.seconds_until_trial() == expected


def test_cooldown_resets_after_recovery():
    clock = Clock()
    b = breaker(clock)
    fail(b, 3)
    clock.now += 10
    b.allow()
    b.record_failure()            # cooldown now 20
    clock.now += 20
    b.allow()
    b.record_success()            # recovered
    fail(b, 3)
    assert b.seconds_until_trial() == 10
    assert b.times_opened == 3

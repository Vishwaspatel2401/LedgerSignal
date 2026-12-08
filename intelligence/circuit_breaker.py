"""A circuit breaker for calls to Claude.

When Claude is down (timeouts, 429s, 5xx), retrying every call just waits
out every timeout and adds load to a service that is already struggling.
The breaker notices a run of failures and stops calling for a while:

    closed     normal: calls go through. failure_threshold failures in a row
               -> open.
    open       no calls at all until the cooldown has passed. Callers get an
               immediate "unavailable" instead of waiting on a timeout.
    half_open  after the cooldown, exactly one trial call goes through.
               Success -> closed. Failure -> open again, with the cooldown
               doubled (up to max_cooldown), so a long outage is probed less
               and less often.

Only outages count as failures. A reply that arrives but can't be used (bad
JSON) means Claude is up, so it counts as a success here.

Thread-safe: the enrichment worker and the NL query endpoint share one
breaker, from different threads.
"""
import threading
import time
from collections.abc import Callable

CLOSED = "closed"
OPEN = "open"
HALF_OPEN = "half_open"


class CircuitBreaker:
    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        cooldown_seconds: float = 30.0,
        max_cooldown_seconds: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.failure_threshold = failure_threshold
        self.base_cooldown = cooldown_seconds
        self.max_cooldown = max_cooldown_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._state = CLOSED
        self._failures = 0
        self._cooldown = cooldown_seconds
        self._open_until = 0.0
        self._trial_in_flight = False
        self.times_opened = 0  # for logs and drills

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    def allow(self) -> bool:
        """Whether a call may go out now. In half_open, only the first caller
        gets True: it's the trial."""
        with self._lock:
            if self._state == CLOSED:
                return True
            if self._state == OPEN:
                if self._clock() < self._open_until:
                    return False
                self._state = HALF_OPEN
                self._trial_in_flight = False
            # HALF_OPEN
            if self._trial_in_flight:
                return False
            self._trial_in_flight = True
            return True

    def record_success(self) -> None:
        with self._lock:
            self._state = CLOSED
            self._failures = 0
            self._cooldown = self.base_cooldown
            self._trial_in_flight = False

    def record_failure(self) -> None:
        with self._lock:
            if self._state == HALF_OPEN:
                # The trial failed: still down. Wait longer before the next one.
                self._cooldown = min(self._cooldown * 2, self.max_cooldown)
                self._open()
                return
            self._failures += 1
            if self._state == CLOSED and self._failures >= self.failure_threshold:
                self._open()

    def seconds_until_trial(self) -> float:
        """How long until a call may go out again; 0 if one may go now."""
        with self._lock:
            if self._state != OPEN:
                return 0.0
            return max(0.0, self._open_until - self._clock())

    def _open(self) -> None:
        self._state = OPEN
        self._open_until = self._clock() + self._cooldown
        self._trial_in_flight = False
        self._failures = 0
        self.times_opened += 1

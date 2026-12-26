"""How often the Ask page may be used, by everyone together.

A question costs money, and the live demo's password is shared, so there's no
user to count per. A token bucket: BURST questions straight away, then one more
every SECONDS_PER_QUESTION. The Go service limits key lookups the same way
(ingestion/internal/ratelimit). In memory, so it's per process.

This slows spending down. What stops it is the spend limit set in the Claude
Console.
"""
import threading
import time
from collections.abc import Callable

BURST = 10
SECONDS_PER_QUESTION = 120


class AskLimit:
    def __init__(self, burst: int = BURST, seconds_per_question: float = SECONDS_PER_QUESTION,
                 clock: Callable[[], float] = time.monotonic):
        self._burst = burst
        self._seconds = seconds_per_question
        self._clock = clock
        self._lock = threading.Lock()  # /query runs on several threads
        self._tokens = float(burst)
        self._updated = clock()

    def allow(self) -> bool:
        """May one more question be asked now? Saying yes uses it up."""
        with self._lock:
            now = self._clock()
            self._tokens = min(self._burst, self._tokens + (now - self._updated) / self._seconds)
            self._updated = now
            if self._tokens < 1:
                return False
            self._tokens -= 1
            return True

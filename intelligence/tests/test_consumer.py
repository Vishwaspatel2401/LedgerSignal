"""Unit tests for consumer.handle_message: what happens to one message.

No Kafka, no database. Each test hands handle_message a fake record and fake
process / dead_letter / sleep functions, and checks what got called.
"""
import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from intelligence import consumer

FIXTURE = Path(__file__).resolve().parents[2] / "schemas" / "fixtures" / "event_v2.json"


def record(value: bytes, *, offset=7):
    return SimpleNamespace(topic="normalized-transactions", partition=2, offset=offset,
                           key=b"acct-1", value=value, headers=[])


def valid_event(**overrides) -> bytes:
    event = json.loads(FIXTURE.read_text())
    event.update(overrides)
    return json.dumps(event).encode()


class Recorder:
    """Fake process / dead_letter / sleep that remember how they were called."""

    def __init__(self, fail_times=0):
        self.fail_times = fail_times
        self.processed = []
        self.dead = []
        self.sleeps = []

    async def process(self, event):
        self.processed.append(event.plaid_transaction_id)
        if len(self.processed) <= self.fail_times:
            raise RuntimeError(f"db down (call {len(self.processed)})")

    async def dead_letter(self, rec, *, reason, error, attempts):
        self.dead.append((rec.offset, reason, str(error), attempts))

    async def sleep(self, seconds):
        self.sleeps.append(seconds)


def run(rec, r: Recorder):
    return asyncio.run(consumer.handle_message(
        rec, process=r.process, dead_letter=r.dead_letter, sleep=r.sleep))


def test_valid_event_is_processed_once():
    r = Recorder()
    assert run(record(valid_event()), r) == consumer.PROCESSED
    assert len(r.processed) == 1
    assert r.dead == [] and r.sleeps == []


@pytest.mark.parametrize("value", [
    b"not json at all",
    b"",
    json.dumps({"schema_version": 2}).encode(),             # missing fields
    valid_event(amount=12.5),                                  # number, not a string
    valid_event(schema_version=1),                             # wrong version
    valid_event(surprise="field"),                             # extra="forbid"
])
def test_invalid_message_goes_straight_to_dlq(value):
    r = Recorder()
    assert run(record(value), r) == consumer.DEAD_LETTERED
    assert r.processed == []          # never attempted
    assert r.sleeps == []             # no retries: it would fail the same way
    [(offset, reason, _, attempts)] = r.dead
    assert (offset, reason, attempts) == (7, "invalid_message", 0)


def test_removed_event_is_skipped():
    r = Recorder()
    assert run(record(valid_event(event_type="removed")), r) == consumer.SKIPPED
    assert r.processed == [] and r.dead == []


def test_transient_failure_is_retried_with_backoff():
    r = Recorder(fail_times=2)        # fails twice, works on the 3rd try
    assert run(record(valid_event()), r) == consumer.PROCESSED
    assert len(r.processed) == 3
    assert r.sleeps == [1.0, 2.0]     # exponential backoff
    assert r.dead == []


def test_persistent_failure_goes_to_dlq_after_max_attempts():
    r = Recorder(fail_times=99)
    assert run(record(valid_event()), r) == consumer.DEAD_LETTERED
    assert len(r.processed) == consumer.MAX_ATTEMPTS
    assert r.sleeps == [1.0, 2.0]     # no sleep after the last attempt
    [(_, reason, error, attempts)] = r.dead
    assert reason == "processing_failed"
    assert attempts == consumer.MAX_ATTEMPTS
    assert "db down (call 3)" in error  # the last error is the one recorded


def test_dlq_failure_propagates_so_offset_is_not_committed():
    async def broken_dlq(*args, **kwargs):
        raise ConnectionError("DLQ unreachable")

    with pytest.raises(ConnectionError):
        asyncio.run(consumer.handle_message(
            record(b"garbage"), process=Recorder().process, dead_letter=broken_dlq))


def test_dlq_headers():
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    headers = dict(consumer.dlq_headers(
        record(b"x", offset=41), reason="processing_failed",
        error=ValueError("boom " * 500), attempts=3, now=now))

    assert headers["dlq.reason"] == b"processing_failed"
    assert headers["dlq.attempts"] == b"3"
    assert headers["dlq.original_topic"] == b"normalized-transactions"
    assert headers["dlq.original_partition"] == b"2"
    assert headers["dlq.original_offset"] == b"41"
    assert headers["dlq.failed_at"] == b"2026-12-08T12:00:00+00:00"
    assert headers["dlq.error"].startswith(b"ValueError: boom")
    assert len(headers["dlq.error"]) == consumer.MAX_ERROR_HEADER_CHARS  # truncated
    assert all(isinstance(v, bytes) for v in headers.values())

"""A consumer must survive its group rebalancing, against a real broker.

A rebalance happens whenever an instance joins or leaves the group: scaling
up, a rolling deploy, one instance restarting. While it's in progress, Kafka
rejects offset commits. The consumer used to treat that as fatal, so one
instance joining stopped the others, their leaving caused another rebalance,
and every instance went down. The full Berka replay hit exactly that: all
three instances dead after 4,136 of 1,056,320 transactions (docs/bugs.md).

Here one consumer is busy committing message by message when a second one
joins its group. Both must still be running at the end, and every message
must have been handled. Some may be handled twice (a message whose commit
was rejected is read again by its partition's new owner); that is
at-least-once delivery, and harmless because scoring is an upsert.
"""
import asyncio
import time

import pytest

from intelligence import consumer
from intelligence.tests.test_dlq_kafka import committed_offsets, event_bytes, names, produce  # noqa: F401

MESSAGES = 400
SECONDS_PER_MESSAGE = 0.03  # slow enough that the second consumer joins mid-stream


def test_consumer_survives_a_rebalance(kafka_brokers, names):  # noqa: F811
    async def scenario():
        await consumer.ensure_topic(kafka_brokers, names["topic"], 3)
        await produce(kafka_brokers, names["topic"], [
            (f"acct-{i % 9}".encode(), event_bytes(f"txn-{i}"), None) for i in range(MESSAGES)
        ])

        handled = []

        async def process(event):
            await asyncio.sleep(SECONDS_PER_MESSAGE)
            handled.append(event.plaid_transaction_id)

        def start():
            return asyncio.create_task(consumer.consume_forever(
                topic=names["topic"], dlq_topic=names["dlq"], group_id=names["group"],
                bootstrap_servers=kafka_brokers, process=process,
            ))

        first = start()
        second = None
        try:
            deadline = time.monotonic() + 60
            while len(handled) < 10:
                assert time.monotonic() < deadline, "first consumer never got going"
                if first.done():
                    first.result()
                await asyncio.sleep(0.05)

            second = start()  # forces a rebalance while the first is mid-stream

            while time.monotonic() < deadline:
                for task in (first, second):
                    if task.done():
                        task.result()  # re-raises the crash, if that's why it stopped
                        pytest.fail("a consumer stopped without an error")
                committed, end = await committed_offsets(kafka_brokers, names["group"], names["topic"])
                if committed == end:
                    break
                await asyncio.sleep(0.5)
            else:
                pytest.fail(f"offsets never fully committed: committed={committed} end={end}")

            assert not first.done() and not second.done()
        finally:
            for task in (first, second):
                if task:
                    task.cancel()
            await asyncio.gather(*(t for t in (first, second) if t), return_exceptions=True)
        return handled

    handled = asyncio.run(scenario())
    assert set(handled) == {f"txn-{i}" for i in range(MESSAGES)}

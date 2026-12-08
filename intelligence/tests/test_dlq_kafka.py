"""DLQ tests against a real Redpanda broker.

Every test makes its own uniquely named topics and consumer group and
deletes the topics afterwards, so it never touches the real
normalized-transactions topic or the real consumer group's offsets.
Scoring is replaced by a fake `process`, so no database is needed.
"""
import asyncio
import json
import time
import uuid
from pathlib import Path

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from intelligence import consumer, replay_dlq

FIXTURE = json.loads(
    (Path(__file__).resolve().parents[2] / "schemas" / "fixtures" / "event_v2.json").read_text()
)


def event_bytes(plaid_id: str) -> bytes:
    return json.dumps({**FIXTURE, "plaid_transaction_id": plaid_id}).encode()


@pytest.fixture
def names(kafka_brokers):
    """Unique topic and group names, with the topics deleted afterwards."""
    suffix = uuid.uuid4().hex[:8]
    n = {
        "topic": f"test-main-{suffix}",
        "dlq": f"test-main-{suffix}.dlq",
        "group": f"test-group-{suffix}",
        "replay_group": f"test-replay-{suffix}",
    }
    yield n

    async def cleanup():
        admin = AIOKafkaAdminClient(bootstrap_servers=kafka_brokers)
        await admin.start()
        try:
            existing = set(await admin.list_topics())
            doomed = [t for t in (n["topic"], n["dlq"]) if t in existing]
            if doomed:
                await admin.delete_topics(doomed)
        finally:
            await admin.close()

    asyncio.run(cleanup())


async def produce(brokers, topic, messages):
    """messages: list of (key, value, headers)."""
    producer = AIOKafkaProducer(bootstrap_servers=brokers, acks="all")
    await producer.start()
    try:
        for key, value, headers in messages:
            await producer.send_and_wait(topic, key=key, value=value, headers=headers or [])
    finally:
        await producer.stop()


async def read_all(brokers, topic):
    """Every message currently in a topic, without a consumer group."""
    c = AIOKafkaConsumer(bootstrap_servers=brokers, enable_auto_commit=False)
    await c.start()
    try:
        tps = [TopicPartition(topic, p) for p in await consumer.topic_partitions(brokers, topic)]
        if not tps:
            return []
        c.assign(tps)
        await c.seek_to_beginning(*tps)
        end = await c.end_offsets(tps)
        out = []
        while [tp for tp in tps if await c.position(tp) < end[tp]]:
            for records in (await c.getmany(timeout_ms=1000)).values():
                out.extend(records)
        return out
    finally:
        await c.stop()


async def committed_offsets(brokers, group, topic):
    c = AIOKafkaConsumer(bootstrap_servers=brokers, group_id=group, enable_auto_commit=False)
    await c.start()
    try:
        tps = [TopicPartition(topic, p) for p in await consumer.topic_partitions(brokers, topic)]
        end = await c.end_offsets(tps)
        return {tp.partition: (await c.committed(tp)) or 0 for tp in tps}, \
               {tp.partition: end[tp] for tp in tps}
    finally:
        await c.stop()


def test_ensure_topic_is_idempotent(kafka_brokers, names):
    asyncio.run(consumer.ensure_topic(kafka_brokers, names["dlq"], 1))
    asyncio.run(consumer.ensure_topic(kafka_brokers, names["dlq"], 1))  # already exists: no error


def test_consumer_dead_letters_and_commits(kafka_brokers, names):
    """Good, garbage and poison messages go in. Good is processed, the other
    two land in the DLQ with the right headers, and every offset is committed."""

    async def scenario():
        await consumer.ensure_topic(kafka_brokers, names["topic"], 3)
        await produce(kafka_brokers, names["topic"], [
            (b"acct-1", event_bytes("txn_good"), None),
            (b"acct-2", b"{not json", None),
            (b"acct-3", event_bytes("txn_poison"), None),
        ])

        processed = []

        async def process(event):
            processed.append(event.plaid_transaction_id)
            if event.plaid_transaction_id == "txn_poison":
                raise RuntimeError("scoring blew up")

        async def no_sleep(_):
            pass

        task = asyncio.create_task(consumer.consume_forever(
            topic=names["topic"], dlq_topic=names["dlq"], group_id=names["group"],
            bootstrap_servers=kafka_brokers, process=process, sleep=no_sleep,
        ))
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if task.done():
                    task.result()  # surface a crash
                committed, end = await committed_offsets(kafka_brokers, names["group"], names["topic"])
                if committed == end:
                    break
                await asyncio.sleep(0.5)
            else:
                pytest.fail(f"offsets never fully committed: committed={committed} end={end}")
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        return processed, await read_all(kafka_brokers, names["dlq"])

    processed, dlq = asyncio.run(scenario())

    assert processed.count("txn_good") == 1
    assert processed.count("txn_poison") == consumer.MAX_ATTEMPTS

    by_key = {r.key: r for r in dlq}
    assert set(by_key) == {b"acct-2", b"acct-3"}

    garbage = by_key[b"acct-2"]
    assert garbage.value == b"{not json"  # original bytes, untouched
    gh = dict(garbage.headers)
    assert gh["dlq.reason"] == b"invalid_message"
    assert gh["dlq.attempts"] == b"0"
    assert gh["dlq.original_topic"] == names["topic"].encode()

    poison = by_key[b"acct-3"]
    assert poison.value == event_bytes("txn_poison")
    ph = dict(poison.headers)
    assert ph["dlq.reason"] == b"processing_failed"
    assert ph["dlq.attempts"] == str(consumer.MAX_ATTEMPTS).encode()
    assert b"scoring blew up" in ph["dlq.error"]


def test_replay_moves_dlq_messages_back_once(kafka_brokers, names):
    async def scenario():
        await consumer.ensure_topic(kafka_brokers, names["topic"], 3)
        await consumer.ensure_topic(kafka_brokers, names["dlq"], 1)
        await produce(kafka_brokers, names["dlq"], [
            (b"acct-1", event_bytes("txn_a"), [("dlq.reason", b"processing_failed")]),
            (b"acct-2", event_bytes("txn_b"), [("dlq.reason", b"processing_failed")]),
        ])
        args = dict(bootstrap_servers=kafka_brokers, dlq_topic=names["dlq"],
                    target_topic=names["topic"], group_id=names["replay_group"], out=lambda _: None)

        dry = await replay_dlq.replay(**args, dry_run=True)
        after_dry = await read_all(kafka_brokers, names["topic"])
        first = await replay_dlq.replay(**args)
        second = await replay_dlq.replay(**args)
        target = await read_all(kafka_brokers, names["topic"])
        return dry, after_dry, first, second, target

    dry, after_dry, first, second, target = asyncio.run(scenario())

    assert dry == 2 and after_dry == []           # dry run changes nothing
    assert first == 2                             # the real run replays both...
    assert second == 0                            # ...and remembers it did
    assert sorted((r.key, r.value) for r in target) == [
        (b"acct-1", event_bytes("txn_a")),
        (b"acct-2", event_bytes("txn_b")),
    ]


def test_replay_respects_limit(kafka_brokers, names):
    async def scenario():
        await consumer.ensure_topic(kafka_brokers, names["topic"], 1)
        await consumer.ensure_topic(kafka_brokers, names["dlq"], 1)
        await produce(kafka_brokers, names["dlq"],
                      [(b"k", event_bytes(f"txn_{i}"), None) for i in range(3)])
        args = dict(bootstrap_servers=kafka_brokers, dlq_topic=names["dlq"],
                    target_topic=names["topic"], group_id=names["replay_group"], out=lambda _: None)
        return await replay_dlq.replay(**args, limit=2), await replay_dlq.replay(**args)

    assert asyncio.run(scenario()) == (2, 1)

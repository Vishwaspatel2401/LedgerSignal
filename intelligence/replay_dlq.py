"""Send dead-lettered messages back to the main topic, once the cause is fixed.

Run from the repo root:

    intelligence/venv/bin/python -m intelligence.replay_dlq --dry-run
    intelligence/venv/bin/python -m intelligence.replay_dlq
    intelligence/venv/bin/python -m intelligence.replay_dlq --limit 10

How it works:
  - It reads the DLQ with its own consumer group (KAFKA_DLQ_REPLAY_GROUP_ID),
    so it remembers where it stopped: running it twice doesn't replay the
    same messages twice.
  - It only reads up to the end of the DLQ as it was when the run started.
    If a replayed message fails again it lands back in the DLQ, and this run
    won't pick it up again in a loop.
  - For each message it re-publishes the original key and value to the main
    topic, waits for the broker to confirm, and only then commits its DLQ
    offset. A crash in between means the message is replayed twice, which
    is safe: the consumer's upsert is idempotent.
  - --dry-run prints what would be replayed and changes nothing.
"""
import argparse
import asyncio
import sys

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from . import config
from .consumer import topic_partitions


async def replay(
    *,
    bootstrap_servers: str,
    dlq_topic: str,
    target_topic: str,
    group_id: str,
    dry_run: bool = False,
    limit: int | None = None,
    out=print,
) -> int:
    """Replay messages from dlq_topic to target_topic. Returns how many were
    replayed (or, with dry_run, how many would have been)."""
    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = None if dry_run else AIOKafkaProducer(bootstrap_servers=bootstrap_servers, acks="all")

    await consumer.start()
    try:
        if producer:
            await producer.start()

        partitions = await topic_partitions(bootstrap_servers, dlq_topic)
        if not partitions:
            out(f"DLQ topic {dlq_topic!r} does not exist; nothing to replay.")
            return 0

        tps = [TopicPartition(dlq_topic, p) for p in partitions]
        consumer.assign(tps)
        end = await consumer.end_offsets(tps)
        # Partitions that still have unread messages, up to `end`.
        remaining = {tp for tp in tps if await consumer.position(tp) < end[tp]}

        count = 0
        while remaining and (limit is None or count < limit):
            batches = await consumer.getmany(*remaining, timeout_ms=1000)
            for tp, records in batches.items():
                for record in records:
                    if record.offset >= end[tp] or (limit is not None and count >= limit):
                        remaining.discard(tp)
                        break
                    headers = dict(record.headers or [])
                    reason = headers.get("dlq.reason", b"?").decode()
                    # First line only: pydantic errors run to many lines.
                    error = headers.get("dlq.error", b"").decode().partition("\n")[0]
                    out(f"{tp.topic}[{tp.partition}]@{record.offset} reason={reason} error={error}")

                    if not dry_run:
                        await producer.send_and_wait(target_topic, value=record.value, key=record.key)
                        await consumer.commit({tp: record.offset + 1})
                    count += 1

                    if record.offset + 1 >= end[tp]:
                        remaining.discard(tp)

        verb = "would replay" if dry_run else "replayed"
        out(f"{verb} {count} message(s) from {dlq_topic} to {target_topic}")
        return count
    finally:
        await consumer.stop()
        if producer:
            await producer.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="print what would be replayed; change nothing")
    parser.add_argument("--limit", type=int, default=None, help="replay at most N messages")
    args = parser.parse_args(argv)

    asyncio.run(replay(
        bootstrap_servers=config.KAFKA_BROKERS,
        dlq_topic=config.KAFKA_DLQ_TOPIC,
        target_topic=config.KAFKA_TOPIC,
        group_id=config.KAFKA_DLQ_REPLAY_GROUP_ID,
        dry_run=args.dry_run,
        limit=args.limit,
    ))
    return 0


if __name__ == "__main__":
    sys.exit(main())

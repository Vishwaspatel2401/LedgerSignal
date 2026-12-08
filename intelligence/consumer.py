"""The Kafka consumer loop — reads NormalizedTransactionEvent messages off the
topic Go publishes to, scores each one, and writes the result to risk_signals.

What happens to each message:

  1. It can't be parsed or fails the v2 contract  -> dead-letter queue (DLQ),
     no retries: the same bytes will fail the same way every time.
  2. It's a "removed" event                       -> skipped, nothing to score.
  3. Scoring fails                                -> retried MAX_ATTEMPTS times
     with exponential backoff, then sent to the DLQ.
  4. Scoring succeeds                             -> done.

Only after one of those outcomes is the message's offset committed. So a
crash halfway through means the message is read again on restart
(at-least-once delivery), and no message is ever silently dropped: it is
either processed, skipped on purpose, or parked in the DLQ where
`python -m intelligence.replay_dlq` can send it back.

A commit can also be refused because the consumer group rebalanced while
the message was being handled (an instance joined or left). That isn't an
error: the message is read again by whichever instance owns its partition
now, and scoring it twice is harmless (save_assessment is an upsert).
"""
import asyncio
import logging
from datetime import datetime, timezone
from typing import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import CommitFailedError, IllegalStateError
from sqlalchemy import and_, case, func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from . import config
from .db import SessionLocal
from .models import RiskSignal
from .risk_engine import RiskAssessment, score_transaction
from .schemas import NormalizedTransactionEvent

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
BACKOFF_BASE_SECONDS = 1.0
MAX_ERROR_HEADER_CHARS = 500
DLQ_PARTITIONS = 1

# Kafka's error code for "topic already exists" in a CreateTopics response.
_TOPIC_ALREADY_EXISTS = 36

# Outcomes returned by handle_message (also what the logs and tests check).
PROCESSED = "processed"
SKIPPED = "skipped"
DEAD_LETTERED = "dead_lettered"

ProcessFn = Callable[[NormalizedTransactionEvent], Awaitable[None]]
DeadLetterFn = Callable[..., Awaitable[None]]
SleepFn = Callable[[float], Awaitable[None]]


async def consume_forever(
    *,
    topic: str | None = None,
    dlq_topic: str | None = None,
    group_id: str | None = None,
    bootstrap_servers: str | None = None,
    process: ProcessFn | None = None,
    sleep: SleepFn = asyncio.sleep,
) -> None:
    """Runs until cancelled — meant to be launched as a background asyncio
    task from the FastAPI app's lifespan (see main.py).

    The keyword arguments default to the values in config; tests pass their
    own topics and a fake `process` so they can run against a real broker
    without touching the real topics or the database.
    """
    topic = topic or config.KAFKA_TOPIC
    dlq_topic = dlq_topic or config.KAFKA_DLQ_TOPIC
    group_id = group_id or config.KAFKA_GROUP_ID
    bootstrap_servers = bootstrap_servers or config.KAFKA_BROKERS

    await ensure_topic(bootstrap_servers, dlq_topic, DLQ_PARTITIONS)

    producer = AIOKafkaProducer(bootstrap_servers=bootstrap_servers, acks="all")
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        # "earliest" so a brand-new consumer group (or one whose offsets were
        # deliberately reset) replays the topic from the start, rather than
        # silently skipping everything published before it first connected —
        # this is exactly the "replay by resetting the consumer group" story
        # from the README's Section 9a.
        auto_offset_reset="earliest",
        # Off: auto-commit commits on a timer, whether or not the message was
        # actually handled. A crash right after an auto-commit would lose
        # every message read since. We commit ourselves, after handling.
        enable_auto_commit=False,
    )
    await producer.start()
    try:
        await consumer.start()
    except BaseException:
        await producer.stop()
        raise
    logger.info(
        "Kafka consumer started (topic=%s, dlq=%s, group=%s)", topic, dlq_topic, group_id
    )

    dead_letter = DeadLetterPublisher(producer, dlq_topic)
    try:
        async for record in consumer:
            # If this raises (only possible when the DLQ itself is down), the
            # offset is NOT committed and the loop dies. On restart the same
            # message is read again. Better to stop than to commit a message
            # that went nowhere.
            await handle_message(
                record, process=process, dead_letter=dead_letter.send, sleep=sleep
            )
            await commit(consumer, record)
    finally:
        await consumer.stop()
        await producer.stop()


async def commit(consumer, record) -> bool:
    """Commit past `record`. Returns False if a rebalance got in the way.

    While the group rebalances, Kafka refuses commits (CommitFailedError),
    and once it's done the partition may belong to another instance
    (IllegalStateError: not assigned). Both used to stop the loop, so one
    instance joining took down every other one, and their leaving caused
    the next rebalance: the full Berka replay lost all three instances that
    way (docs/bugs.md). Now the loop carries on. The message stays
    uncommitted, so the partition's owner reads it again from the last
    committed offset: at-least-once, and re-scoring is an upsert.
    """
    try:
        await consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})
        return True
    except (CommitFailedError, IllegalStateError) as exc:
        logger.warning(
            "commit for %s[%d]@%d refused during a rebalance (%s); "
            "it will be read again by the partition's owner",
            record.topic, record.partition, record.offset, type(exc).__name__,
        )
        return False

async def handle_message(
    record,
    *,
    dead_letter: DeadLetterFn,
    process: ProcessFn | None = None,
    sleep: SleepFn = asyncio.sleep,
) -> str:
    """Decide what happens to one Kafka record. Returns PROCESSED, SKIPPED or
    DEAD_LETTERED. Raises only if dead_letter raises.

    Kept free of any Kafka client so it can be unit-tested with fakes.
    """
    process = process or _process_in_thread

    try:
        event = NormalizedTransactionEvent.model_validate_json(record.value)
    except Exception as exc:
        logger.warning(
            "invalid message at %s[%d]@%d, sending to DLQ: %s",
            record.topic, record.partition, record.offset, exc,
        )
        await dead_letter(record, reason="invalid_message", error=exc, attempts=0)
        return DEAD_LETTERED

    if event.event_type == "removed":
        # The transaction no longer exists at the bank (e.g. a pending one
        # that posted under a new ID). There's nothing to score. Its old
        # risk signal is kept for history, and every query hides it through
        # transactions.removed_at.
        logger.info("skipping removed transaction plaid_transaction_id=%s", event.plaid_transaction_id)
        return SKIPPED

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            await process(event)
            return PROCESSED
        except Exception as exc:
            if attempt == MAX_ATTEMPTS:
                logger.exception(
                    "giving up on plaid_transaction_id=%s after %d attempts, sending to DLQ",
                    event.plaid_transaction_id, attempt,
                )
                await dead_letter(record, reason="processing_failed", error=exc, attempts=attempt)
                return DEAD_LETTERED
            delay = BACKOFF_BASE_SECONDS * 2 ** (attempt - 1)  # 1s, 2s, ...
            logger.warning(
                "attempt %d/%d failed for plaid_transaction_id=%s (%s), retrying in %.1fs",
                attempt, MAX_ATTEMPTS, event.plaid_transaction_id, exc, delay,
            )
            await sleep(delay)

    raise AssertionError("unreachable")  # the loop always returns


class DeadLetterPublisher:
    """Copies a failed record to the DLQ topic: same key, same value bytes,
    plus headers saying why it failed and where it came from."""

    def __init__(self, producer: AIOKafkaProducer, dlq_topic: str):
        self._producer = producer
        self._topic = dlq_topic

    async def send(self, record, *, reason: str, error: BaseException, attempts: int) -> None:
        await self._producer.send_and_wait(
            self._topic,
            value=record.value,
            key=record.key,
            headers=dlq_headers(record, reason=reason, error=error, attempts=attempts),
        )


def dlq_headers(record, *, reason: str, error: BaseException, attempts: int,
                now: datetime | None = None) -> list[tuple[str, bytes]]:
    now = now or datetime.now(timezone.utc)
    error_text = f"{type(error).__name__}: {error}"[:MAX_ERROR_HEADER_CHARS]
    return [
        ("dlq.reason", reason.encode()),
        ("dlq.error", error_text.encode()),
        ("dlq.attempts", str(attempts).encode()),
        ("dlq.original_topic", record.topic.encode()),
        ("dlq.original_partition", str(record.partition).encode()),
        ("dlq.original_offset", str(record.offset).encode()),
        ("dlq.failed_at", now.isoformat().encode()),
    ]


async def ensure_topic(bootstrap_servers: str, topic: str, partitions: int) -> None:
    """Create a topic if it doesn't exist. An existing topic is left alone.

    The intelligence service owns its DLQ topic, the same way the Go service
    owns the main topic (see EnsureTopic in ingestion/internal/kafka).
    """
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        response = await admin.create_topics(
            [NewTopic(name=topic, num_partitions=partitions, replication_factor=1)]
        )
    finally:
        await admin.close()
    # aiokafka reports per-topic errors in the response instead of raising.
    for name, code, message in response.topic_errors:
        if code not in (0, _TOPIC_ALREADY_EXISTS):
            raise RuntimeError(f"could not create topic {name}: error {code} {message}")


async def topic_partitions(bootstrap_servers: str, topic: str) -> list[int]:
    """The topic's partition numbers, or [] if it doesn't exist.

    Checks list_topics first: on a broker with auto-create enabled (Redpanda
    in dev mode), describing a missing topic would quietly create it.
    """
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        if topic not in await admin.list_topics():
            return []
        [described] = await admin.describe_topics([topic])
        return sorted(p["partition"] for p in described["partitions"])
    finally:
        await admin.close()


async def _process_in_thread(event: NormalizedTransactionEvent) -> None:
    # SQLAlchemy + psycopg2 here are synchronous (blocking) calls, but the
    # consumer runs inside an asyncio event loop. asyncio.to_thread runs the
    # blocking DB work on a separate thread, so the event loop (and the
    # FastAPI routes sharing it) isn't stalled by a slow query.
    await asyncio.to_thread(_process_event, event)


def _process_event(event: NormalizedTransactionEvent) -> None:
    with SessionLocal() as session:
        assessment = score_transaction(session, event)
        save_assessment(session, event.plaid_transaction_id, assessment)
        session.commit()

    logger.info(
        "scored plaid_transaction_id=%s risk_level=%s risk_score=%s",
        event.plaid_transaction_id,
        assessment.level,
        assessment.score,
    )


def save_assessment(session: Session, plaid_transaction_id: str, assessment: RiskAssessment) -> None:
    """Upsert the rule-based result. Claude is never called here: the
    enrichment worker adds the summary later (decision 49), so a slow or
    dead Claude can't delay or lose a score.

    Idempotent, because at-least-once delivery means the same event can
    arrive twice. On a repeat:
      - same score, level and reasons: the existing summary still fits, so
        it's kept, along with its enrichment state. (Before, a redelivered
        message overwrote it with NULL whenever enrichment was skipped.)
      - anything changed: the old summary explains the wrong thing, so it's
        cleared and the row goes back in the enrichment queue.
    income_classification is left alone: it describes the transaction, not
    its risk reasons. The worker refreshes it with the next summary.
    """
    stmt = insert(RiskSignal).values(
        plaid_transaction_id=plaid_transaction_id,
        risk_score=assessment.score,
        risk_level=assessment.level,
        reasons=assessment.reasons,
    )
    unchanged = and_(
        RiskSignal.risk_score == stmt.excluded.risk_score,
        RiskSignal.risk_level == stmt.excluded.risk_level,
        RiskSignal.reasons == stmt.excluded.reasons,
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[RiskSignal.plaid_transaction_id],
        set_={
            "risk_score": stmt.excluded.risk_score,
            "risk_level": stmt.excluded.risk_level,
            "reasons": stmt.excluded.reasons,
            "risk_summary": case((unchanged, RiskSignal.risk_summary), else_=None),
            "enriched_at": case((unchanged, RiskSignal.enriched_at), else_=None),
            "enrichment_attempts": case((unchanged, RiskSignal.enrichment_attempts), else_=0),
            "updated_at": case((unchanged, RiskSignal.updated_at), else_=func.now()),
        },
    )
    session.execute(stmt)

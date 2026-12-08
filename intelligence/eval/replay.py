"""Replay a real, labelled dataset through the real pipeline and measure it.

    python -m intelligence.eval.replay ieee-cis --zip ~/datasets/ieee-cis/ieee-fraud-detection.zip
    python -m intelligence.eval.replay berka --dir ~/datasets/berka

What a run does:
  1. Drops and recreates the dataset's evaluation database (for example
     ledgersignal_ieee_eval). It refuses to touch any database whose name
     doesn't end in "_eval".
  2. Applies the real schema with the Go migrations (go run ./cmd/migrate).
  3. Writes every transaction into the transactions table, as the Go sync
     would have. The fraud labels are not written anywhere.
  4. Recreates the evaluation topic and publishes one v2 event per
     transaction, keyed by account, like the outbox relay does.
  5. Starts the real intelligence service (uvicorn intelligence.main:app)
     pointed at that database and topic, with no Claude key, and waits until
     every transaction has a risk score. Then stops it.
  6. Writes a report (report.py): what the rules flagged, a
     transaction-by-transaction check against reference_rules.py, and
     scoring speed. IEEE-CIS adds precision and recall against its labels;
     Berka, which has none, adds how often ordinary accounts are flagged.

So the numbers come from the same consumer, risk engine and schema the demo
runs, not from a separate script. The dev database and topic are never
touched.

    --report-only   report on the last run without replaying
    --load-only     stop after step 3 (to time the engine by hand)
    --limit N       only the first N rows (a quick smoke run)
    --instances N   service instances sharing the work (default 3, one per partition)
"""
import argparse
import asyncio
import csv
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Callable
from pathlib import Path

import psycopg2
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from intelligence import config
from intelligence.consumer import ensure_topic

from . import berka, ieee_cis, report
from .dataset import EvalTransaction

REPO = Path(__file__).resolve().parents[2]
TOPIC_PARTITIONS = 3  # same as the Go service's topic (kafka.TopicPartitions)
SERVICE_PORT = 8101
STALL_SECONDS = 120


@dataclass(frozen=True)
class Dataset:
    item_id: str
    database: str
    topic: str
    out: Path


DATASETS = {
    "ieee-cis": Dataset(ieee_cis.ITEM_ID, "ledgersignal_ieee_eval", "ledgersignal.eval.ieee-cis",
                        REPO / "docs" / "results" / "ieee-cis.md"),
    "berka": Dataset(berka.ITEM_ID, "ledgersignal_berka_eval", "ledgersignal.eval.berka",
                     REPO / "docs" / "results" / "berka.md"),
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="dataset", required=True)
    for name, source_flag, source_help in (
        ("ieee-cis", "--zip", "path to ieee-fraud-detection.zip"),
        ("berka", "--dir", "directory holding trans.tsv"),
    ):
        p = sub.add_parser(name)
        p.add_argument(source_flag, dest="source", required=True, help=source_help)
        p.add_argument("--limit", type=int, help="only the first N rows")
        p.add_argument("--database", default=DATASETS[name].database)
        p.add_argument("--topic", default=DATASETS[name].topic)
        p.add_argument("--instances", type=int, default=TOPIC_PARTITIONS,
                       help="service instances to run (more than the partition count would sit idle)")
        p.add_argument("--out", default=str(DATASETS[name].out))
        mode = p.add_mutually_exclusive_group()
        mode.add_argument("--report-only", action="store_true")
        mode.add_argument("--load-only", action="store_true")
    args = parser.parse_args()
    dataset = DATASETS[args.dataset]

    if not args.database.endswith("_eval"):
        sys.exit(f"refusing to use database {args.database!r}: the name must end in _eval")
    url = make_url(config.DATABASE_URL).set(database=args.database)

    print(f"reading {args.source} ...", flush=True)
    reader: Callable = ieee_cis.read if args.dataset == "ieee-cis" else berka.read
    rows = list(reader(args.source, args.limit))
    txns: list[EvalTransaction] = [t for t, _ in rows]
    print(f"  {len(txns):,} transactions", flush=True)

    scoring = None
    if not args.report_only:
        reset_database(url)
        migrate(url)
        load(url, txns, dataset.item_id)
        if args.load_only:
            print("loaded; stopping as asked (--load-only)")
            return
        asyncio.run(recreate_topic(args.topic))
        asyncio.run(publish(args.topic, txns))
        scoring = score_with_service(url, args.topic, len(txns), args.instances)

    engine = create_engine(_dsn(url))
    try:
        run = report.collect(engine, txns, scoring, args.limit, TOPIC_PARTITIONS)
    finally:
        engine.dispose()
    missing = len(run.txns) - len(run.scored)
    if missing:
        # A report on part of the data reads like a result and isn't one: it
        # would have replaced the real one with numbers from the first 0.4%.
        sys.exit(f"{missing:,} of {len(run.txns):,} transactions were never scored; "
                 f"no report written (logs: {scoring['logs'] if scoring else 'n/a'})")
    if args.dataset == "ieee-cis":
        text_out = report.ieee_cis(run, {t.plaid_transaction_id: fraud for t, fraud in rows})
    else:
        text_out = report.berka(run)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(text_out)
    print(text_out)
    print(f"written to {args.out}")


# --- 1-3: database ------------------------------------------------------------

def _dsn(url) -> str:
    return url.render_as_string(hide_password=False)


def reset_database(url) -> None:
    name = url.database
    assert name.endswith("_eval")  # checked in main(); never drop anything else
    admin = psycopg2.connect(_dsn(make_url(config.DATABASE_URL)))
    admin.autocommit = True  # CREATE/DROP DATABASE can't run in a transaction
    with admin.cursor() as cur:
        cur.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        cur.execute(f'CREATE DATABASE "{name}"')
    admin.close()
    print(f"reset database {name}", flush=True)


def migrate(url) -> None:
    subprocess.run(
        ["go", "run", "./cmd/migrate"],
        cwd=REPO / "ingestion",
        env={**os.environ, "DATABASE_URL": _dsn(url)},
        check=True,
    )


def load(url, txns, item_id: str) -> None:
    """COPY is much faster than INSERTs for half a million rows. One items
    row first, because transactions.item_id references it."""
    started = time.monotonic()
    conn = psycopg2.connect(_dsn(url))
    with conn, conn.cursor() as cur:
        # Not a real Plaid item, so there's no access token to store.
        cur.execute(
            "INSERT INTO items (item_id, access_token_encrypted) VALUES (%s, ''::bytea)",
            (item_id,),
        )
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        for t in txns:
            writer.writerow([
                item_id, t.account_id, t.plaid_transaction_id, json.dumps(t.raw),
                str(t.amount), t.currency, t.category, t.day.isoformat(), "false",
            ])
        buffer.seek(0)
        cur.copy_expert(
            "COPY transactions (item_id, account_id, plaid_transaction_id, raw_payload,"
            " amount, iso_currency_code, category, transaction_date, pending)"
            " FROM STDIN WITH (FORMAT csv)",
            buffer,
        )
        cur.execute("ANALYZE transactions")
    conn.close()
    print(f"loaded {len(txns):,} transactions in {time.monotonic() - started:.1f}s", flush=True)


# --- 4: Kafka -----------------------------------------------------------------

async def recreate_topic(topic: str) -> None:
    """A fresh topic each run, so a run never reads a previous run's events."""
    admin = AIOKafkaAdminClient(bootstrap_servers=config.KAFKA_BROKERS)
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        stale = [t for t in (topic, f"{topic}.dlq") if t in existing]
        if stale:
            await admin.delete_topics(stale)
            for _ in range(50):  # deletion finishes asynchronously
                if not set(stale) & set(await admin.list_topics()):
                    break
                await asyncio.sleep(0.2)
    finally:
        await admin.close()
    await ensure_topic(config.KAFKA_BROKERS, topic, TOPIC_PARTITIONS)


def event_for(t: EvalTransaction) -> dict:
    """The same v2 event the Go service builds (buildTransactionEvent)."""
    return {
        "schema_version": 2,
        "event_type": "added",
        "account_id": t.account_id,
        "plaid_transaction_id": t.plaid_transaction_id,
        "amount": str(t.amount),
        "currency": t.currency,
        "pending": False,
        "pending_transaction_id": None,
        "timestamp": f"{t.day.isoformat()}T00:00:00Z",
        "raw_payload": t.raw,
    }


async def publish(topic: str, txns) -> None:
    started = time.monotonic()
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BROKERS, acks="all", linger_ms=20)
    await producer.start()
    try:
        pending = []
        for t in txns:
            pending.append(await producer.send(
                topic,
                key=t.account_id.encode(),
                value=json.dumps(event_for(t)).encode(),
            ))
            if len(pending) >= 10_000:
                await asyncio.gather(*pending)
                pending.clear()
        await asyncio.gather(*pending)
    finally:
        await producer.stop()
    print(f"published {len(txns):,} events in {time.monotonic() - started:.1f}s", flush=True)


# --- 5: the real service ------------------------------------------------------

def score_with_service(url, topic: str, expected: int, instances: int) -> dict:
    """Run the intelligence service on the evaluation database and topic
    until every transaction is scored (or progress stops).

    Several instances share one consumer group, so Kafka gives each its own
    partitions: the same way the service would scale in production. Scores
    don't depend on which instance handles what, because every row is
    already in the database before any event is published.
    """
    log_dir = Path(tempfile.mkdtemp(prefix="ledgersignal-eval-"))
    env = {
        **os.environ,
        "DATABASE_URL": _dsn(url),
        "KAFKA_TOPIC": topic,
        "KAFKA_DLQ_TOPIC": f"{topic}.dlq",
        # A new group each run: it starts from the beginning of the topic.
        "KAFKA_GROUP_ID": f"intelligence-eval-{int(time.time())}",
        # No Claude calls: an evaluation shouldn't cost money, and scoring
        # doesn't depend on Claude anyway (decision 49).
        "ANTHROPIC_API_KEY": "",
    }
    print(f"starting {instances} intelligence service instance(s) (logs: {log_dir})", flush=True)
    services = []
    for i in range(instances):
        with open(log_dir / f"service-{i}.log", "w") as log:
            services.append(subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "intelligence.main:app", "--port", str(SERVICE_PORT + i)],
                cwd=REPO, env=env, stdout=log, stderr=subprocess.STDOUT,
            ))
    engine = create_engine(_dsn(url))
    started = time.monotonic()
    last_count, last_progress = -1, time.monotonic()
    try:
        while True:
            time.sleep(5)
            for i, service in enumerate(services):
                if service.poll() is not None:
                    raise SystemExit(f"a service instance exited early (code {service.returncode}); see {log_dir}")
                # A consumer that stops leaves its process running and says so
                # on /health (503), so an orchestrator can restart it. Waiting
                # for the process to exit would wait forever.
                if consumer_stopped(SERVICE_PORT + i):
                    raise SystemExit(f"service instance {i}'s Kafka consumer stopped; see {log_dir}/service-{i}.log")
            with engine.connect() as conn:
                count = conn.execute(text("SELECT count(*) FROM risk_signals")).scalar()
            elapsed = time.monotonic() - started
            rate = count / elapsed if elapsed else 0
            eta = (expected - count) / rate if rate else float("inf")
            print(f"  scored {count:,}/{expected:,}  {rate:,.0f}/s  eta {eta / 60:.1f} min", flush=True)
            if count >= expected:
                break
            if count != last_count:
                last_count, last_progress = count, time.monotonic()
            elif time.monotonic() - last_progress > STALL_SECONDS:
                print(f"  no progress for {STALL_SECONDS}s; stopping with {expected - count:,} unscored")
                break
    finally:
        for service in services:
            service.terminate()
        for service in services:
            service.wait(timeout=30)
        engine.dispose()
    return {"seconds": time.monotonic() - started, "instances": instances, "logs": str(log_dir)}



def consumer_stopped(port: int) -> bool:
    """True if the instance on this port reports its consumer has stopped.
    An instance that isn't answering yet (still starting) counts as fine:
    the process-exit check above catches one that never starts."""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2):
            return False
    except urllib.error.HTTPError as exc:
        return exc.code == 503
    except OSError:
        return False

if __name__ == "__main__":
    main()

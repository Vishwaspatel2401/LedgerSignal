"""Replay a real, labelled dataset through the real pipeline and measure it.

    python -m intelligence.eval.replay --zip ~/datasets/ieee-cis/ieee-fraud-detection.zip

What a run does:
  1. Drops and recreates the evaluation database (ledgersignal_eval). It
     refuses to touch any database whose name doesn't end in "_eval".
  2. Applies the real schema with the Go migrations (go run ./cmd/migrate).
  3. Writes every transaction into the transactions table, as the Go sync
     would have. The fraud labels are not written anywhere.
  4. Recreates the evaluation topic and publishes one v2 event per
     transaction, keyed by account, like the outbox relay does.
  5. Starts the real intelligence service (uvicorn intelligence.main:app)
     pointed at that database and topic, with no Claude key, and waits until
     every transaction has a risk score. Then stops it.
  6. Writes a report: precision and recall against the labels, a
     transaction-by-transaction check against reference_rules.py, how much
     the account definition matters, and scoring speed.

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
import random
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from intelligence import config
from intelligence.consumer import ensure_topic
from intelligence.risk_engine import score_transaction_id

from . import ieee_cis, reference_rules
from .metrics import FLAG_LEVELS, confusion

REPO = Path(__file__).resolve().parents[2]
EVAL_DATABASE = "ledgersignal_eval"
EVAL_TOPIC = "ledgersignal.eval.ieee-cis"
TOPIC_PARTITIONS = 3  # same as the Go service's topic (kafka.TopicPartitions)
SERVICE_PORT = 8101
STALL_SECONDS = 120
LATENCY_SAMPLE = 500


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--zip", required=True, help="path to ieee-fraud-detection.zip")
    parser.add_argument("--limit", type=int, help="only the first N rows")
    parser.add_argument("--database", default=EVAL_DATABASE)
    parser.add_argument("--topic", default=EVAL_TOPIC)
    parser.add_argument("--instances", type=int, default=TOPIC_PARTITIONS,
                        help="service instances to run (more than the partition count would sit idle)")
    parser.add_argument("--out", default=str(REPO / "docs" / "results" / "ieee-cis.md"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--report-only", action="store_true")
    mode.add_argument("--load-only", action="store_true")
    args = parser.parse_args()

    if not args.database.endswith("_eval"):
        sys.exit(f"refusing to use database {args.database!r}: the name must end in _eval")
    url = make_url(config.DATABASE_URL).set(database=args.database)

    print(f"reading {args.zip} ...", flush=True)
    rows = list(ieee_cis.read(args.zip, args.limit))
    txns = [t for t, _ in rows]
    labels = {t.plaid_transaction_id: fraud for t, fraud in rows}
    print(f"  {len(txns):,} transactions, {sum(labels.values()):,} fraud", flush=True)

    scoring = None
    if not args.report_only:
        reset_database(url)
        migrate(url)
        load(url, txns)
        if args.load_only:
            print("loaded; stopping as asked (--load-only)")
            return
        asyncio.run(recreate_topic(args.topic))
        asyncio.run(publish(args.topic, txns))
        scoring = score_with_service(url, args.topic, len(txns), args.instances)

    report = build_report(url, txns, labels, scoring, args)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(report)
    print(report)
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


def load(url, txns) -> None:
    """COPY is much faster than INSERTs for half a million rows. One items
    row first, because transactions.item_id references it."""
    started = time.monotonic()
    conn = psycopg2.connect(_dsn(url))
    with conn, conn.cursor() as cur:
        # Not a real Plaid item, so there's no access token to store.
        cur.execute(
            "INSERT INTO items (item_id, access_token_encrypted) VALUES (%s, ''::bytea)",
            (ieee_cis.ITEM_ID,),
        )
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        for t in txns:
            writer.writerow([
                ieee_cis.ITEM_ID, t.account_id, t.plaid_transaction_id, json.dumps(t.raw),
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


def event_for(t: ieee_cis.EvalTransaction) -> dict:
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
            for service in services:
                if service.poll() is not None:
                    raise SystemExit(f"a service instance exited early (code {service.returncode}); see {log_dir}")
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


# --- 6: report ----------------------------------------------------------------

def pct(x: float) -> str:
    return f"{x:.1%}"


def build_report(url, txns, labels, scoring, args) -> str:
    engine = create_engine(_dsn(url))
    with engine.connect() as conn:
        stored = {
            row.plaid_transaction_id: row
            for row in conn.execute(text(
                "SELECT plaid_transaction_id, risk_score, risk_level, reasons FROM risk_signals"
            ))
        }
        first, last = conn.execute(text("SELECT min(created_at), max(created_at) FROM risk_signals")).one()
    latencies = time_engine(engine, txns)
    engine.dispose()

    scored = [t for t in txns if t.plaid_transaction_id in stored]
    unscored = len(txns) - len(scored)
    lines = [
        "# IEEE-CIS: risk engine against real fraud labels",
        "",
        f"Generated by `python -m intelligence.eval.replay` on {datetime.now(timezone.utc):%Y-%m-%d}."
        " Every number below comes from the real pipeline: events through Kafka, scored by the"
        " intelligence service's consumer and risk engine, stored in `risk_signals`.",
        "",
        f"- Transactions: **{len(txns):,}** ({sum(labels.values()):,} fraud,"
        f" {pct(sum(labels.values()) / len(txns))}), {len({t.account_id for t in txns}):,} accounts",
        f"- Scored by the service: **{len(scored):,}**" + (f" (**{unscored:,} missing**)" if unscored else ""),
    ]
    if args.limit:
        lines.append(f"- Smoke run: first {args.limit:,} rows only")

    # Precision and recall.
    lines += ["", "## Precision and recall", "",
              "| Flagged when | Flagged | Precision | Lift over random | Recall |", "|---|---|---|---|---|"]
    for name, levels in FLAG_LEVELS.items():
        c = confusion((stored[t.plaid_transaction_id].risk_level in levels, labels[t.plaid_transaction_id])
                      for t in scored)
        lines.append(f"| {name} | {c.flagged:,} ({pct(c.flag_rate)}) | {pct(c.precision)} |"
                     f" {c.lift:.1f}x | {pct(c.recall)} |")
    lines.append(f"\nRandom flagging would have precision {pct(sum(labels.values()) / len(txns))}"
                 " (the fraud rate), so lift is precision divided by that.")

    # Each rule on its own.
    fired = {t.plaid_transaction_id: reference_rules.rules_in(
        float(stored[t.plaid_transaction_id].risk_score), stored[t.plaid_transaction_id].reasons)
        for t in scored}
    lines += ["", "## Each rule on its own", "",
              "| Rule | Fired on | Precision when it fired | Fraud it caught |", "|---|---|---|---|"]
    for rule in (reference_rules.AMOUNT_HIGH, reference_rules.AMOUNT_MEDIUM,
                 reference_rules.VELOCITY, reference_rules.NEW_CATEGORY):
        c = confusion((rule in fired[t.plaid_transaction_id], labels[t.plaid_transaction_id]) for t in scored)
        lines.append(f"| {rule} | {c.flagged:,} ({pct(c.flag_rate)}) | {pct(c.precision)} | {pct(c.recall)} |")
    first_day: dict = {}
    for t in txns:
        first_day[t.account_id] = min(t.day, first_day.get(t.account_id, t.day))
    no_history = sum(1 for t in scored if t.day == first_day[t.account_id])
    lines.append(f"\n{no_history:,} transactions ({pct(no_history / len(scored))}) are on their"
                 " account's first day, so the amount rule has no history to compare with.")

    # Cross-check.
    reference = reference_rules.score_all(txns)
    mismatches = [
        t.plaid_transaction_id for t in scored
        if (float(stored[t.plaid_transaction_id].risk_score), stored[t.plaid_transaction_id].risk_level,
            fired[t.plaid_transaction_id])
        != (reference[t.plaid_transaction_id].score, reference[t.plaid_transaction_id].level,
            reference[t.plaid_transaction_id].rules)
    ]
    lines += ["", "## Cross-check against reference_rules.py", "",
              f"The same rules re-implemented in plain Python over the whole dataset in memory"
              f" disagree with the pipeline on **{len(mismatches):,}** of {len(scored):,} transactions"
              " (score, level or which rules fired)."]
    for pid in mismatches[:5]:
        s, r = stored[pid], reference[pid]
        lines.append(f"- `{pid}`: pipeline {float(s.risk_score)} {s.risk_level} {sorted(fired[pid])},"
                     f" reference {r.score} {r.level} {sorted(r.rules)}")

    # Account definition.
    keys = {
        "card1": lambda t: ":".join(t.account_id.split(":")[:2]),
        "card1 + addr1": lambda t: t.account_id.rsplit(":", 1)[0],
        "card1 + addr1 + card start day (used above)": lambda t: t.account_id,
    }
    lines += ["", "## How much the account definition matters", "",
              "The dataset has no account ID, so one is built (decision 53). Same rules, same data,"
              " three definitions, scored with reference_rules.py:", "",
              "| Account = | Accounts | Flagged | Precision | Lift | Recall |", "|---|---|---|---|---|---|"]
    for name, key in keys.items():
        scores = reference_rules.score_all(txns, key)
        c = confusion((scores[t.plaid_transaction_id].level != "LOW", labels[t.plaid_transaction_id]) for t in txns)
        lines.append(f"| {name} | {len({key(t) for t in txns}):,} | {pct(c.flag_rate)} | {pct(c.precision)} |"
                     f" {c.lift:.1f}x | {pct(c.recall)} |")

    # Speed.
    lines += ["", "## Speed", ""]
    if scoring:
        lines.append(f"- Whole run through Kafka: {len(scored):,} scored in {scoring['seconds'] / 60:.1f} min"
                     f" ({len(scored) / scoring['seconds']:,.0f} per second,"
                     f" {scoring['instances']} service instance(s), {TOPIC_PARTITIONS} partitions)")
    if first and last and last > first:
        lines.append(f"- First to last stored score: {(last - first).total_seconds() / 60:.1f} min")
    lines.append(f"- Risk engine alone, {len(latencies)} random transactions:"
                 f" median {statistics.median(latencies):.1f} ms,"
                 f" p95 {statistics.quantiles(latencies, n=20)[-1]:.1f} ms")

    lines += ["", "## What this does and doesn't show", "",
              "- The labels mark a whole customer as fraud from the first chargeback on, so a fraudster's"
              " \"normal\" history is often fraud too. Rules that look for a change from normal can't see that.",
              "- ProductCD (5 values) stands in for category, so the new-category rule mostly fires on an"
              " account's first transactions.",
              "- These are three hand-set rules, not a trained model. The point is an honest, reproducible"
              " number from the real pipeline, not a competitive score.", ""]
    return "\n".join(lines)


def time_engine(engine, txns) -> list[float]:
    """Milliseconds for risk_engine to score a random sample, straight from
    the database (no Kafka), to show what the queries themselves cost."""
    sample = random.Random(0).sample(txns, min(LATENCY_SAMPLE, len(txns)))
    out = []
    with Session(engine) as session:
        for t in sample:
            started = time.perf_counter()
            score_transaction_id(session, t.plaid_transaction_id)
            out.append((time.perf_counter() - started) * 1000)
    return out


if __name__ == "__main__":
    main()

# LedgerSignal

[![CI](https://github.com/Vishwaspatel2401/LedgerSignal/actions/workflows/ci.yml/badge.svg)](https://github.com/Vishwaspatel2401/LedgerSignal/actions/workflows/ci.yml)

Transaction ingestion and risk-scoring pipeline built on the Plaid Sandbox API. A Go
service ingests and normalizes bank transactions and publishes them to Kafka; a Python
service consumes them, scores them against a rule engine, enriches them with Claude, and
serves both a REST API and an MCP server over the results.

Status: runs locally end to end. The dashboard is in progress and nothing is deployed yet.

## Architecture

```
Plaid Sandbox
     │  webhooks + /transactions/sync (stored cursor, all pages)
     ▼
┌──────────────────────────────────┐
│ ingestion (Go, :8080)            │
│  webhook → sync_requests table   │
│  sync workers claim from it      │
│  sync → one DB transaction:      │
│   rows + outbox events + cursor  │
│  outbox relay → publish in order │
└──────────┬───────────────────────┘
           │ NormalizedTransactionEvent v2, keyed by account_id
           ▼
    Redpanda / Kafka (:19092)
    topic: normalized-transactions (3 partitions)
           │ group: intelligence-service, manual commits
           ▼
┌──────────────────────────────────┐        ┌──────────────────────┐
│ intelligence (Python, :8000)     │        │ mcp_server (stdio)   │
│  aiokafka consumer, 3 retries    │        │  3 tools over the DB │
│  risk engine (point-in-time)     │        └──────────────────────┘
│   → rule score saved, no Claude  │
│  enrichment worker → Claude      │
│   (8s timeout, circuit breaker)  │
│  FastAPI: REST + NL query        │
└──────┬───────────────────┬───────┘
       │                   │ still failing after retries, or invalid
       │                   ▼
       │        normalized-transactions.dlq
       │                   │ replay_dlq (manual, after a fix)
       │                   └──► back to normalized-transactions
       ▼
   dashboard (React + Vite, :5173)
```

The two services never call each other. Kafka is the only channel between them, so the
latency-sensitive ingestion path never blocks on the LLM-dependent enrichment path. If the
Python service is down, events queue on the topic and webhook handling is unaffected.

Inside the Python service, the same idea applies to Claude. The consumer saves the rule-based
score and never calls Claude. A separate enrichment worker adds Claude's summaries afterwards,
with an 8-second timeout and a circuit breaker. If Claude is slow, rate-limited or down, scoring
runs at full speed and summaries wait in a queue until it's back.

Go never writes to Postgres and Kafka in the same step. A sync stores its changes, one `outbox`
row per event, and the new cursor in a single database transaction. A background relay then
publishes the outbox to Kafka in order and marks each row published. So a change is stored if
and only if its event will be sent, and if Kafka is down, syncs still succeed while events wait
in the outbox.

Postgres is shared, with per-service table ownership. Go writes `items` and `transactions`;
Python writes `risk_signals` and reads the rest. Both write `audit_log`.

## Repository layout

```
ingestion/            Go service
  main.go             wiring, routes, embedded migrations
  internal/api        HTTP handlers, transaction sync
  internal/plaidclient  Plaid SDK wrapper
  internal/storage    pgx queries
  internal/kafka      producer
  internal/outbox     relay: outbox table → Kafka, in order
  internal/syncqueue  sync requests in Postgres: claim, lease, retry
  internal/crypto     AES-GCM token encryption
  internal/webhookverify  Plaid JWT signature verification
  internal/ratelimit  token bucket (limits lookups of new signing keys)
  internal/audit      audit_log writer
  internal/events     Kafka event schema
  migrations/         golang-migrate SQL, embedded and run on startup
  cmd/migrate         apply migrations without starting the service
  scripts/            Sandbox dataset seeding

intelligence/         Python service
  main.py             FastAPI app, consumer lifespan
  consumer.py         aiokafka consumer loop
  risk_engine.py      rule-based scoring
  enrichment.py       one Claude call: summary + income classification, bounded
  enrichment_worker.py  fills in summaries after scoring; --drain for backlogs
  circuit_breaker.py  stops calling Claude during an outage
  fake_claude.py      fake Claude API for tests and drills
  nl_query.py         natural-language query via Claude tool use
  queries.py          shared read queries
  mcp_server.py       MCP server exposing the same queries
  models.py, db.py, schemas.py, config.py
  eval/               income-classification accuracy suite; real-data replay (IEEE-CIS, Berka)

dashboard/            React 19 + Vite + d3
docs/                 design notes, bug log, caveats, project plan
  results/            generated evaluation reports
```

## Quickstart

Requires Go 1.27, Python 3.14, Node 20+, Docker, and Plaid Sandbox credentials.

Start infrastructure. Kafka and Postgres run in Docker only, never natively.

```bash
docker compose up -d
```

Configure `ingestion/.env`:

```
PLAID_CLIENT_ID=...
PLAID_SECRET=...
PLAID_ENV=sandbox
DATABASE_URL=postgres://ledgersignal:devpassword@localhost:5433/ledgersignal?sslmode=disable
ENCRYPTION_KEY=<32-byte key, base64>
KAFKA_BROKERS=localhost:19092
KAFKA_TOPIC=normalized-transactions
```

Create the Python environment from the lockfile, which pins every package with hashes:

```bash
python3.14 -m venv intelligence/venv
intelligence/venv/bin/pip install -r intelligence/requirements.lock
```

Configure `intelligence/.env`:

```
DATABASE_URL=postgresql+psycopg2://ledgersignal:devpassword@localhost:5433/ledgersignal
KAFKA_BROKERS=localhost:19092
KAFKA_TOPIC=normalized-transactions
KAFKA_GROUP_ID=intelligence-service
ANTHROPIC_API_KEY=...
```

Optional: `KAFKA_DLQ_TOPIC` (default `<KAFKA_TOPIC>.dlq`). Each service creates the
topic it writes to on startup, so there's no topic setup step.

Leaving `ANTHROPIC_API_KEY` unset is supported. Scoring works the same; rows simply wait
for a summary. To fill in summaries later (after adding the key, after an outage, or after
`rescore` cleared some):

```bash
intelligence/venv/bin/python -m intelligence.enrichment_worker --drain
```

Run the three processes:

```bash
cd ingestion && go run .
```

```bash
intelligence/venv/bin/uvicorn intelligence.main:app --port 8000 --reload
```

```bash
cd dashboard && npm install && npm run dev
```

Migrations are embedded in the Go binary and applied on startup, so there is no separate
migration step.

Seed data end to end:

```bash
curl -XPOST localhost:8080/dev/sandbox-link
curl -XPOST "localhost:8080/dev/sync-transactions?item_id=<id from above>"
```

## API

### Ingestion service, port 8080

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/link/token` | Create a Plaid Link token for the frontend flow |
| POST | `/link/exchange` | Exchange a public token, encrypt and store the access token |
| POST | `/webhooks/plaid` | Plaid webhook receiver: signature verified, body capped at 64 KiB |
| POST | `/dev/sandbox-link` | Link the built-in `user_good` Sandbox item |
| POST | `/dev/sandbox-link/custom` | Link a Sandbox item seeded with caller-supplied transactions |
| POST | `/dev/sync-transactions` | Pull, normalize and store an item's transactions, and queue their events |
| POST | `/dev/set-webhook` | Point an item's webhook at a local tunnel |
| POST | `/dev/fire-webhook` | Trigger a Sandbox webhook delivery |

Each webhook reply tells Plaid what to do next: 200 received, 401 forged, 413 too big (both
final), and 503 when the signing key can't be checked or the sync request can't be saved right
now (retried by Plaid). A 200 is only sent once the sync request is in Postgres, so a crash
can't lose it ([decision 64](docs/decisions.md)). Rejections are written to `audit_log`,
summarized past 10 a minute ([decision 63](docs/decisions.md)).

### Intelligence service, port 8000

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/health` | Liveness, plus the Claude circuit state and how many rows await a summary |
| GET | `/transactions?limit=` | Recent transactions left-joined with their risk signal |
| GET | `/accounts` | Linked items with transaction counts |
| GET | `/summary` | Account count, 7-day flagged counts, 30-day spend |
| POST | `/query` | Natural-language question, answered via Claude tool use |

`/query` gives Claude a fixed set of read-only tools and caps the loop at 5 tool rounds.
Claude never sees or writes SQL directly.

## Event schema

One message per transaction change, keyed by `account_id` so a single account's events
always land on the same partition and stay ordered.

```json
{
  "schema_version": 2,
  "event_type": "added",
  "account_id": "string",
  "plaid_transaction_id": "string",
  "amount": "42.10",
  "currency": "USD",
  "pending": false,
  "pending_transaction_id": null,
  "timestamp": "RFC3339",
  "raw_payload": {}
}
```

- `amount` is a two-decimal string, never a float. Positive means money out, following Plaid's convention.
- `event_type` is the `/transactions/sync` list the change came from: `added`, `modified` or `removed`. A removed transaction is soft-deleted (`removed_at`) and its event is not scored.
- `pending_transaction_id` links a posted transaction to the pending one it replaces.

The contract is `schemas/normalized_transaction_event.v2.json`. Go (`internal/events`) and
Python (`intelligence/schemas.py`) each have contract tests that check their model against
that schema and a shared fixture, so a field change on one side fails a test instead of
silently breaking the other.

## Failed messages and replay

The consumer commits a message's offset only after the message is handled, so a crash means it's
read again, never lost (at-least-once). The risk-signal write is an idempotent upsert, so a
second read is harmless.

| Message | What happens |
| --- | --- |
| Valid, scored fine | Done |
| `event_type` is `removed` | Skipped: nothing to score |
| Not valid JSON, or fails the v2 contract | Sent to the dead-letter topic at once (retrying can't help) |
| Valid, but scoring fails | Retried 3 times (waits 1s, then 2s), then sent to the dead-letter topic |

Dead-lettered messages go to `normalized-transactions.dlq` unchanged (same key and value), with
`dlq.*` headers: the reason, the error, the attempt count, and the original topic, partition
and offset. If the dead-letter topic itself can't be written, the consumer stops without
committing and `/health` returns 503.

Once the cause is fixed, send them back:

```bash
intelligence/venv/bin/python -m intelligence.replay_dlq --dry-run
intelligence/venv/bin/python -m intelligence.replay_dlq --limit 10
intelligence/venv/bin/python -m intelligence.replay_dlq
```

Replay remembers where it stopped, and only reads up to where the dead-letter topic ended when
it started, so a message that fails again doesn't loop. The reasoning is in
`docs/decisions.md` (decisions 33 to 38).

## Data model

| Table | Owner | Notes |
| --- | --- | --- |
| `items` | Go | `access_token_encrypted BYTEA`, unique `item_id` |
| `transactions` | Go | Unique `plaid_transaction_id`, `raw_payload JSONB` preserved |
| `risk_signals` | Python | Unique `plaid_transaction_id`, `reasons JSONB`, `risk_summary`, `income_classification` |
| `audit_log` | both | `event_type`, optional `item_id`, `detail JSONB` |
| `outbox` | Go | Events waiting for the relay: `event_key`, `payload JSONB`, `published_at` (NULL until sent); published rows pruned after 7 days |

Uniqueness on `plaid_transaction_id` in both `transactions` and `risk_signals` is what makes
the pipeline idempotent. Duplicate webhook deliveries and Kafka replays both upsert instead
of erroring, so resetting the consumer group offset re-scores history cleanly.

## Risk scoring

Rules run against the account's own history, not global thresholds. "History" means the
account's live transactions dated **before** this one, so a score depends only on what was
known on that date. Later transactions never change it, and re-scoring or replaying gives the
same answer. The amount is read from the stored row, not the event.

| Rule | Condition | Score |
| --- | --- | --- |
| Large amount, high | ≥ 5x the account's average before this date | 40 |
| Large amount, medium | ≥ 3x the account's average before this date | 20 |
| Velocity | ≥ 5 transactions on the same day | 25 |
| New category | No earlier transaction in this category | 15 |

Total score maps to `HIGH` at 50 and above, `MEDIUM` at 20 and above, otherwise `LOW`. Each
firing rule appends a human-readable reason to `reasons`.

After a rule change, re-score what's already stored:

```bash
intelligence/venv/bin/python -m intelligence.rescore --dry-run
intelligence/venv/bin/python -m intelligence.rescore
```

It only rewrites rows whose score, level or reasons changed, all in one database transaction.
It clears their Claude `risk_summary`, because that summary explained the old reasons, and it
keeps `income_classification`. Running it twice changes nothing the second time.

Claude then adds a plain-English `risk_summary`, and classifies credits as salary, gig
income, transfer, refund, or other. That happens after the score is saved, in the enrichment
worker, highest risk first. A summary is only saved if the row's score, level and reasons are
still the ones it describes.

## Evaluation

### Risk engine against real fraud labels (IEEE-CIS)

The rules are run against [IEEE-CIS Fraud Detection](https://www.kaggle.com/competitions/ieee-fraud-detection):
590,540 real e-commerce transactions from Vesta, each labelled fraud or not (3.5% fraud). The
replay goes through the real system: transactions written as the Go sync would, one v2 event each
through Kafka, scored by three instances of the intelligence service. It uses its own database and
topic, and the labels are never written to the database.

```bash
intelligence/venv/bin/python -m intelligence.eval.replay ieee-cis --zip path/to/ieee-fraud-detection.zip
```

Latest run ([full report](docs/results/ieee-cis.md)), flagging MEDIUM or HIGH:

| | Result |
|---|---|
| Flagged | 13.2% of transactions |
| Precision | **7.1%**, 2.0x the 3.5% you'd get flagging at random |
| Recall | **26.8%** of fraud flagged |
| Cross-check | a separate in-memory implementation of the rules agrees on all 590,540 |
| Speed | 784 transactions/s through Kafka (3 instances); 1.4 ms median to score one |

What it shows:
- **Velocity does almost all the work** (7.2% precision). The large-amount rules were worse than
  random (2.5–2.9%) until they needed 5 earlier transactions and compared like with like
  (decision 60): now 3.7–4.2%, just above random. That also means the amount rule can't score
  80% of these transactions, whose accounts are too new, so HIGH (which needs a large amount) is
  rare and not useful on its own.
- **The account definition matters as much as the rules.** The dataset has no account ID. Using
  `card1` alone gives 1.1x random; card + billing address + the card's first-use day gives 2.0x
  ([decision 53](docs/decisions.md)).
- **The thresholds aren't the bottleneck.** 840 settings were tuned on the first 4 months and
  judged on the last 2: the best gained 0.002 F1 and no precision, so the hand-set numbers stay
  ([sweep](docs/results/ieee-cis-thresholds.md), decision 61).
- **Real volume found two bugs** that demo data never could: a missing index (58 ms → 1 ms per
  score, decision 54) and a rounding error that missed amounts of exactly 3x (decision 55).

What it isn't: three hand-set rules, not a trained model, so it's no match for competition
scores. The labels mark a whole customer as fraud after a chargeback, so a fraudster's "normal"
history is often fraud too, which rules that look for a change from normal can't see.

The data isn't in this repository. The competition rules allow non-commercial use for research
and education, and don't allow redistributing the data, so only code and aggregate results are
published here. To reproduce, accept the rules on Kaggle and download the zip.

### Risk engine on ordinary bank accounts (Berka)

IEEE-CIS measures what the rules catch. The other half is what they cost: how many alerts ordinary
customers get. [Berka](https://relational.fel.cvut.cz/dataset/Financial) (the PKDD'99 Czech bank
dataset) has 1,056,320 real transactions on 4,500 current accounts from 1993–1998: deposits,
withdrawals, transfers, pensions, interest and fees. It has no fraud labels, so every flag is
counted as a false alarm. Money in is made negative to match Plaid, and the category comes from
the payment's stated purpose (pension, household bill, loan) or else the kind of operation
([decision 56](docs/decisions.md)).

```bash
# Export the transactions from CTU's public MariaDB (guest account) to a folder outside the repo
mkdir -p ~/datasets/berka
docker run --rm -e MYSQL_PWD=ctu-relational mariadb:lts mariadb -h relational.fel.cvut.cz \
  -u guest --batch financial \
  -e "SELECT trans_id, account_id, date, type, operation, amount, k_symbol FROM trans" \
  > ~/datasets/berka/trans.tsv
intelligence/venv/bin/python -m intelligence.eval.replay berka --dir ~/datasets/berka
```

Latest run ([full report](docs/results/berka.md)):

| | Result |
|---|---|
| Flagged MEDIUM or HIGH | **1.3%** of transactions, down from 6.6% at the first run |
| Alert load | 0.07 alerts per account per active month (was 0.37); 5.8% of account-months get one |
| Accounts flagged at least once | 3,402 of 4,500 (75.6%, was 99.7%) |
| Cross-check | the in-memory rules agree on all 1,056,320 |
| Speed | 752 transactions/s through Kafka (3 instances); 1.5 ms median to score one |

What it shows:
- **False alarms fell by 80% over two fixes, measured on both datasets each time.** The first
  run flagged 6.6% and nearly every customer. Each fix was checked against IEEE-CIS too, so
  fewer alerts didn't quietly cost the fraud it catches:

  | Amount rule compares with | Berka flagged | IEEE-CIS precision / recall |
  |---|---|---|
  | All earlier transactions | 6.6% | 6.8% / 27.4% |
  | Same direction (money in vs out) | 4.8% | 6.8% / 27.4% |
  | Same category and direction, at least 5 | **1.3%** | **7.1% / 26.8%** |
- **"Typical for this account" has to mean typical for this kind of transaction.** One average
  over money in and out let small interest credits make every salary look large, and large
  salaries hide unusual spending ([decision 59](docs/decisions.md)). Within one direction, a
  monthly 5.00 fee and a 1,000 cash withdrawal still don't belong in one average. Now a
  transaction is compared with its own category, falling back to its direction for a new
  category, so a large first purchase somewhere new is still caught ([decision 60](docs/decisions.md)).
  A median looked like the fix and made it 4x worse in a what-if: the tiny rows aren't
  outliers, they're most of the history.
- **Long histories made scoring slow, and found a consumer bug.** Berka accounts have a median
  of 208 transactions. The index found an account's rows, but each one was then fetched from the
  table: 4 ms a score and 285/s. A covering index answers the rules from the index alone: 741/s,
  same scores ([decision 57](docs/decisions.md)). Re-running it also showed one instance joining
  late could stop all three consumers in a rebalance; refused commits are now skipped (decision 58).

No licence is stated for the dataset, so only code and aggregate results are published here; the
data stays outside the repository.

### Income classification

Income classification is measured, not assumed.

```bash
cd intelligence && ./venv/bin/python -m intelligence.eval.run_eval
```

Reports overall accuracy, real-Sandbox-only accuracy, synthetic-only accuracy, and a
per-category breakdown. Real and synthetic numbers are reported separately because real
Sandbox data contains no salary or gig-income examples at all.

Latest run: 90% overall, 100% on real Sandbox transactions.

## MCP server

Exposes the same read queries to any MCP client. Registered in `.mcp.json`.

| Tool | Returns |
| --- | --- |
| `get_transaction_risk_summary` | Score, level, reasons, and summary for one transaction |
| `query_spending_by_category` | Category totals over a date range |
| `get_flagged_transactions` | Transactions at a given risk level |

## Security

- Bank credentials are never stored. Plaid Link handles auth and only the access token is kept.
- Access tokens are AES-GCM encrypted before hitting Postgres. The Python ORM has no column mapping for the encrypted token, so it cannot leak a field it was never told about.
- Plaid webhook signatures are verified against Plaid's published key, cached by key ID, rejected past 5 minutes, with `request_body_sha256` checked against the actual body. Tests prove both accept and reject paths.
- The webhook endpoint holds up under attack, measured by a drill against the real service ([results](docs/results/webhook-drill.md)): request bodies are capped, slow clients are timed out, forgeries can't use up a shared limit that genuine webhooks need, and lookups of unknown signing keys are limited and shared. It answers within 8 seconds even when Postgres or Plaid's key endpoint is stuck (decision 65).
- Security-relevant events are written to a queryable `audit_log` table.

## Testing

```bash
cd ingestion && go test ./...
```

Covers AES-GCM round-trip and tamper detection, the sync queue against real Postgres (a request
survives a crash, duplicates fold into one, a webhook during a sync runs it once more, two
instances never sync one item at once, an abandoned claim is taken over, failures back off and
park), webhook signature accept and reject, the webhook endpoint's limits (body size, key
lookups, retryable replies, audit summaries), storage, the Plaid client, the Kafka producer, and the outbox relay: order
kept across batches, a failed publish marks nothing, an unconfirmed publish is sent again,
rows queued mid-publish aren't marked, a second relay waits for the lock, and pruning never
touches unpublished rows.

It also runs **sync integration tests** (`internal/api/sync_integration_test.go`): the
`/transactions/sync` edge cases Plaid's docs warn about, end to end. The real Plaid client calls
a scripted fake Plaid server, and the real sync writes to a fresh Postgres schema built by the
real migrations, and the real outbox relay publishes to Redpanda. Each scenario checks the stored
rows, the cursor and the published events:

| Scenario | Checks |
| --- | --- |
| Initial sync across 3 pages | All pages applied, cursor saved once at the end |
| Modified amount | Updated in place, no duplicate |
| Removed | Soft-deleted, out of totals, removal event sent |
| Pending → posted with a new ID | Counted once, not twice |
| Hold amount differs from posted | Posted amount wins |
| Mutation during pagination | Restarts from the original cursor, ends on fresh data |
| Plaid fails on page 3 of 3 | Nothing stored, retry completes with no gaps or duplicates |
| Kafka down | Sync still succeeds and saves its cursor; events wait in the outbox and are all published, in order, once Kafka is back |
| Failure halfway through applying | Nothing committed: no rows, no cursor, no events |
| Duplicate webhook, run concurrently | Same final state, each event published once |
| Two syncs that saw different data, older one finishes last | The older one can't undo the newer: it finds the cursor moved and syncs again ([decision 62](docs/decisions.md)) |
| Empty sync | Nothing changes, cursor advances |
| Modified twice in one sync | Last version wins |
| Re-added after removal | Live again |
| Added and removed in one sync | Ends removed |

A second test, `sync_recorded_test.go`, replays **real Plaid Sandbox responses** through the same
path. `cmd/record-sandbox-sync` links Plaid's `user_transactions_dynamic` test user, syncs it,
calls `/transactions/refresh` so pending transactions post, syncs again, and saves every raw
response. The recording has 331 transactions on 7 accounts, then 15 pending transactions posting:
each pending ID in `removed`, and its posted version in `added` with `pending_transaction_id`
pointing back. The test checks every stored row and event against an expected state worked out
independently from the recording, and checks that no posted transaction is counted alongside
its pending one. To re-record (needs Plaid Sandbox keys in `ingestion/.env`):

```bash
cd ingestion && go run ./cmd/record-sandbox-sync
```

These need `docker compose up -d`. Without it they're skipped locally; in CI they fail instead.

```bash
cd dashboard && npm run lint && npm run build
```

```bash
intelligence/venv/bin/python -m pytest intelligence/tests
```

Covers the event contract, removed transactions in every rule and query, and the consumer: each
retry and dead-letter path with fakes, plus a real-broker test that sends good, garbage and
poison messages through the consumer and checks the dead-letter topic, the committed offsets,
and replay.

Claude failures are tested through the real Anthropic SDK against `fake_claude.py`, a local
HTTP server that can answer, hang, time out, return 429, 500 or 529, return non-JSON, or drop
the connection. The tests check which failures count as an outage (they feed the circuit
breaker and cost the row nothing) and which count against the row (retried 3 times), that an
open breaker sends no requests at all, and that the queue survives redelivered messages and
re-scores without keeping a summary of out-of-date reasons.

**Claude-down drill** (isolated database and topic, real Go and Python services, fake Claude):

| Phase | Result |
| --- | --- |
| Claude healthy | 50 transactions: scores saved 0.6s after the sync, summaries 2.2s |
| Claude hangs | Scores saved in 0.9s; breaker opened after 10 requests; 50 summaries waiting |
| Claude back | Backlog drained 4s later, 50 requests, breaker closed |
| Same hang, old code | 0 of 50 scored in 90s while `/health` said ok; one message per 2 minutes |

**Webhook drill** (`go run ./cmd/webhook-drill`: the real service against a fake Plaid whose
signing key the drill holds; [full results](docs/results/webhook-drill.md)):

| Attack or load | Before | After |
| --- | --- | --- |
| Five 100 MB bodies | memory 18 → 804 MB | 413, memory 21 MB |
| 200 clients that never finish their headers | all open after 30 s | all closed at 5 s |
| Forgeries at 50/s, genuine webhooks at 1/s | 13 of 20 genuine refused (429) | 20 of 20 accepted |
| Audit rows written during that flood | 1,019 | 30 |
| Forgeries naming a new key ID each time | 49 calls to Plaid | 6 |
| 60 genuine webhooks at once | 50 refused | 60 accepted, none slower than 50 ms |
| 20 duplicate webhooks for one item | 21 Plaid sync calls | 2 |
| Plaid's key endpoint down | 401, which Plaid never retries: webhook lost | 503, retried and synced |
| Killed with 30 syncs accepted, then restarted | 0 of 30 ever synced | 30 of 30, the last after 32 s |
| Postgres stops answering (replies 25 s late, or traffic dropped) | no reply before Plaid's 10 s | 503 at 8 s; retried and synced |
| Postgres slow, stuck, cut off or refusing (5 scenarios, via Toxiproxy) | nothing lost | nothing lost |

The Kafka and Postgres tests need `docker compose up -d`. Without it they're skipped locally;
in CI they fail instead.

## Status

| Area | State |
| --- | --- |
| Plaid linking, normalization, Postgres | Done |
| Durable sync queue, webhooks, retry | Done |
| Kafka producer and consumer | Done |
| Rule-based risk engine | Done |
| Claude enrichment, NL query, MCP | Done |
| Claude off the scoring path: worker, timeouts, circuit breaker | Done |
| Security hardening and audit logging | Done |
| Transactions sync: cursor, pagination, modified and removed | Done |
| Dead-letter topic, retries, replay | Done |
| Transactional outbox for Go → Kafka | Done |
| Real-data evaluation: IEEE-CIS replay, precision and recall | Done |
| Real-data evaluation: Berka replay, false-alarm rate on 1M transactions | Done |
| CI: Go, Python and dashboard, against real Postgres and Redpanda | Done |
| React dashboard | In progress |
| Oracle Cloud deployment | Not started |

Redis was in an early design and was dropped: nothing here is slow enough to need a cache yet.

## Roadmap

Correctness comes first, then new features, and every new feature ships with a measurement.

**Phase 1: correctness**
- Event schema v2: decimal-string amounts, currency, `added`/`modified`/`removed` event types, and pending-to-posted linking. One JSON Schema checked by contract tests on both the Go and Python sides.
- Correct `/transactions/sync`: a stored cursor, full pagination, handling of modified and removed transactions, and a restart on mutation during pagination.
- A dead-letter topic for messages that fail processing, manual offset commits, and a replay command.

All three are done.

**Planned after Phase 1**
- **Cash-flow forecasting and an underwriting summary.** Answers "is this account financially healthy?" alongside "is this transaction risky?". Covers recurring income and bill detection, income stability, and a P10/P50/P90 balance projection that flags a likely shortfall. The underwriting summary gives plain-English reasons rather than a credit-style score. Forecasts are backtested against held-out history.
- **A merchant-name cache.** A messy bank string such as `POS SQ *BLUE BOTTLE` is cleaned up once and stored in Postgres, so the same string is never sent to Claude twice. Reports the cache hit rate and the API calls saved.
- **A cross-item linking velocity rule.** Flags bursts of new bank connections, for example several items linked within 24 hours, which is a common early sign of account-takeover or synthetic-identity fraud. It's one more rule in the risk engine, built on the existing `items.created_at` column, with tests for both the firing and non-firing cases.
- **Latency benchmarks.** k6 load tests against the ingestion service, with p50/p95/p99 latency reported for webhook handling and end-to-end scoring.

## Further reading

`docs/write-up.md` is the build write-up: the architectural decisions, the real bugs, and
the gaps that are still open.

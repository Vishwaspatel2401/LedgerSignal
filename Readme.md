# LedgerSignal

[![CI](https://github.com/Vishwaspatel2401/LedgerSignal/actions/workflows/ci.yml/badge.svg)](https://github.com/Vishwaspatel2401/LedgerSignal/actions/workflows/ci.yml)

Transaction ingestion and risk-scoring pipeline built on the Plaid Sandbox API. A Go
service ingests and normalizes bank transactions and publishes them to Kafka; a Python
service consumes them, scores them against a rule engine, enriches them with Claude, and
serves both a REST API and an MCP server over the results.

Status: runs locally end to end, from linking a bank in the dashboard to a scored, explained
transaction. The deployment is built and tested in CI ([guide](docs/deploy.md)); it isn't live yet.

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

## Why Go and Python

Go handles everything Plaid touches: linking, webhooks, the sync, the outbox. That path has to
answer Plaid within 10 seconds while Postgres or Plaid misbehaves, run many syncs at once, and
ship as one binary; goroutines and contexts with deadlines fit it well. Python handles scoring and
Claude, where the Anthropic SDK, pydantic and the data tooling live. The honest cost: two
toolchains, two CI jobs, and an event contract that could drift, held together by one JSON Schema
and contract tests on both sides. At this scale one language would have worked; the split is
worth it for keeping slow Claude work out of the webhook path, not for raw speed
([decision 1](docs/decisions.md)).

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
  internal/demo       the live demo's made-up customer, one day at a time
  cmd/migrate         apply migrations without starting the service
  cmd/demo-day        nightly job: adds today's purchases to the demo
  scripts/            Sandbox dataset seeding

intelligence/         Python service
  main.py             FastAPI app, consumer lifespan
  consumer.py         aiokafka consumer loop
  risk_engine.py      rule-based scoring
  claude.py           the one way to call Claude: model, timeouts, what counts as an outage
  enrichment.py       asks for one summary + income classification, and says if it's usable
  enrichment_worker.py  fills in summaries after scoring; run by hand for backlogs
  circuit_breaker.py  stops calling Claude during an outage
  fake_claude.py      fake Claude API for tests and drills
  nl_query.py         natural-language query via Claude tool use
  ask_limit.py        how often the Ask page may be used
  queries.py          shared read queries
  mcp_server.py       MCP server exposing the same queries
  models.py, db.py, schemas.py, config.py
  eval/               income-classification and explanation-faithfulness checks; real-data replay (IEEE-CIS, Berka)

dashboard/            React 19 + Vite + d3
deploy/               the live demo: Compose file, Caddy, backups, smoke test
docs/                 design decisions, with their trade-offs; deploy.md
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

Optional: `DASHBOARD_ORIGIN` (default `http://localhost:5173`), the one browser origin allowed to
call the Link routes (decision 68). `PLAID_WEBHOOK_URL` is where Plaid sends webhooks for items linked
from then on; leave it unset on a laptop.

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
topic it writes to on startup, so there's no topic setup step. `DASHBOARD_ORIGIN` works as in the
ingestion service: this one answers a browser only from that origin (decision 70).
`CLAUDE_SUMMARY_LEVELS` (default all) picks which risk levels get a summary, and
`EXIT_WHEN_CONSUMER_STOPS` is for the deployment (decisions 79 and 81).

Leaving `ANTHROPIC_API_KEY` unset is supported. Scoring works the same; rows simply wait
for a summary. To fill in summaries later (after adding the key, after an outage, or after
`rescore` cleared some):

```bash
intelligence/venv/bin/python -m intelligence.enrichment_worker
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

Link a bank from the dashboard: **Link account** opens Plaid Link; in Sandbox, pick any bank and
sign in with Plaid's test login `user_good` / `pass_good`. The first sync is queued as soon as
the bank is linked, so its transactions appear a few seconds later, scored. Open one on the
Transactions page to see Claude's summary above the rules it was written from; **Flagged** and
**High** there find flags of any age, which the latest 50 rows often don't include. Settings and
details are in [dashboard/README.md](dashboard/README.md).

Or seed data end to end without the browser:

```bash
curl -XPOST localhost:8080/dev/sandbox-link
curl -XPOST "localhost:8080/dev/sync-transactions?item_id=<id from above>"
```

## API

### Ingestion service, port 8080

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/link/token` | Create a Plaid Link token for the dashboard |
| POST | `/link/exchange` | Exchange a public token, encrypt and store the access token, queue the first sync |
| POST | `/webhooks/plaid` | Plaid webhook receiver: signature verified, body capped at 64 KiB |
| GET | `/health` | 204 if it can reach Postgres, else 503 |
| POST | `/dev/sandbox-link` | Link the built-in `user_good` Sandbox item and queue its first sync |
| POST | `/dev/sandbox-link/custom` | The same, with transactions the caller supplies |
| POST | `/dev/sync-transactions` | Sync an item now; replies with what changed and how many transactions are `stored` |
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
| GET | `/transactions?limit=&risk=` | Recent transactions with their risk signal and the reasons for it; `risk=flagged` (MEDIUM and HIGH) or `risk=high` reaches back to the most recent flags, however old; `limit` is 1 to 200 |
| GET | `/accounts` | Linked items with transaction counts |
| GET | `/summary` | Account count, 7-day flagged counts, 30-day spend |
| POST | `/query` | Natural-language question, answered via Claude tool use |

`/query` gives Claude a fixed set of read-only tools and caps the loop at 5 tool rounds. It takes 10
questions at once, then one every 2 minutes; past that it answers 429 (decision 81).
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

Rules run against the account's own history, not global thresholds, and fall back to every
account's only when it has too little. "History" means live transactions dated **before** this
one, so a score depends only on what was known on that date. Later transactions never change
it, and re-scoring or replaying gives the same answer. The amount is read from the stored row,
not the event.

| Rule | Condition | Score |
| --- | --- | --- |
| Large amount, high | ≥ 5x the account's average before this date | 40 |
| Large amount, medium | ≥ 3x the account's average before this date | 20 |
| Large amount, new account | ≥ 3x every account's average in this category, when the account has fewer than 5 of its own | 20 |
| Velocity | ≥ 5 transactions on the same day | 25 |
| New category | No earlier transaction in this category, unless Plaid's confidence in it is LOW | 15 |

"The account's average" is over its earlier transactions in the same category and direction (money
in or out), or all of them in that direction if the category has fewer than 5; with fewer than 5
in either, it's every account's earlier ones in that category, kept as daily totals by a database
trigger (decisions 59, 60, 67).

A repeat payment such as rent adds no large-amount points: the account had an amount within 20% of
it with the same merchant at least 20 days before (decision 74).

Total score maps to `HIGH` at 50 and above, `MEDIUM` at 20 and above, otherwise `LOW`. Each
firing rule appends a human-readable reason to `reasons`.

Each score is saved with the version of the rules that made it. After a rule change, see what it
would do to the stored scores, then apply it (decision 73):

```bash
intelligence/venv/bin/python -m intelligence.eval.rules_report
intelligence/venv/bin/python -m intelligence.rescore --dry-run
intelligence/venv/bin/python -m intelligence.rescore
```

Twenty hard cases, including the nine the rules get wrong, are in
[docs/results/hard-cases.md](docs/results/hard-cases.md) (decision 75).

The report ([latest](docs/results/rules.md)) writes nothing to the database. How Plaid's own
practices shaped this is in [docs/plaid-notes.md](docs/plaid-notes.md).

`rescore` only rewrites rows whose score, level or reasons changed, all in one database
transaction; the rest just get the current rule version. It clears their Claude `risk_summary`,
because that summary explained the old reasons, and it keeps `income_classification`. Running it twice changes nothing the second time.

Claude then adds a plain-English `risk_summary`, and classifies credits as salary, gig
income, transfer, refund, or other. That happens after the score is saved, in the enrichment
worker, highest risk first. A summary is only saved if the row's score, level and reasons are
still the ones it describes.

## Evaluation

Every claim here is a measurement; the details follow.

| What | Result |
| --- | --- |
| Risk engine, real fraud labels (IEEE-CIS, 590,540 transactions) | 6.8% precision (1.9x random), 33.1% recall |
| Risk engine, ordinary bank accounts (Berka, 1,056,320 transactions) | 1.5% flagged, all counted as false alarms |
| Income classification (Claude) | 10 of 10, including both real Sandbox transactions |
| Explanation faithfulness (Claude) | 195 of 200 summaries faithful (97.5%), read by hand; the automatic check agrees on all 200 |
| Transactions sync | 13 of 13 end-to-end scenarios; 5 of 5 deliberate bugs caught; confirmed against recorded Sandbox responses |
| Failure drills: data lost | 0 in all six (Postgres killed, Kafka stopped, Claude down, webhook attacks, a crash with syncs accepted, Postgres slow or cut off), after the fixes they led to |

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
| Flagged | 17.0% of transactions |
| Precision | **6.8%**, 1.9x the 3.5% you'd get flagging at random |
| Recall | **33.1%** of fraud flagged |
| HIGH only | 3,599 transactions, 8.8% precision (2.5x random) |
| Cross-check | a separate in-memory implementation of the rules agrees on all 590,540 |
| Speed | 751 transactions/s through Kafka (3 instances); 1.5 ms median to score one |

What it shows:
- **Velocity does most of the work** (7.2% precision). The large-amount rules were worse than
  random (2.5–2.9%) until they needed 5 earlier transactions and compared like with like
  (decision 60): now 3.7–4.2%, just above random.
- **New accounts are now scored on amount too.** 80% of these transactions come from accounts
  with fewer than 5 earlier transactions, so the amount rule used to skip them, and a new
  customer's first large purchase was never flagged. Now they're compared with every account's
  earlier transactions in the same category, for the medium score only (decision 67). It fires on
  4.4% of transactions at 6.3% precision, better than the amount rule on accounts' own history.
  Recall went from 26.8% to 33.1%, precision from 7.1% to 6.8%, and HIGH became useful: 3,599
  alerts at 8.8% precision, where it had been 59 and none of them fraud.
- **The account definition matters as much as the rules.** The dataset has no account ID. Using
  `card1` alone gives 1.1x random; card + billing address + the card's first-use day gives 2.0x
  ([decision 53](docs/decisions.md)).
- **The thresholds aren't the bottleneck.** 840 settings were tuned on the first 4 months and
  judged on the last 2: the best gained 0.001 F1 and lost precision, so the hand-set numbers
  stay ([sweep](docs/results/ieee-cis-thresholds.md), decisions 61 and 67).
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
| Flagged MEDIUM or HIGH | **1.5%** of transactions, down from 6.6% at the first run |
| Alert load | 0.08 alerts per account per active month (was 0.37); 6.6% of account-months get one |
| Accounts flagged at least once | 3,573 of 4,500 (79.4%, was 99.7%) |
| Cross-check | the in-memory rules agree on all 1,056,320 |
| Speed | 766 transactions/s through Kafka (3 instances); 1.0 ms median to score one |

What it shows:
- **False alarms fell by 77% over three changes, measured on both datasets each time.** The
  first run flagged 6.6% and nearly every customer. Each change was checked against IEEE-CIS
  too, so fewer alerts didn't quietly cost the fraud it catches, and the last one, which adds
  alerts, shows what it costs:

  | Amount rule compares with | Berka flagged | IEEE-CIS precision / recall |
  |---|---|---|
  | All earlier transactions | 6.6% | 6.8% / 27.4% |
  | Same direction (money in vs out) | 4.8% | 6.8% / 27.4% |
  | Same category and direction, at least 5 | 1.3% | 7.1% / 26.8% |
  | ...and everyone's average when the account has too few (decision 67) | **1.5%** | **6.8% / 33.1%** |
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

Latest run: 10 of 10, both real Sandbox transactions included. It was 9 of 10 until the prompt
defined each income class: an interest payment had come back as "transfer"
([faithfulness results](docs/results/faithfulness.md)).

### Explanation faithfulness

Claude doesn't score anything: the rules do, and each rule that fires writes its reason. Claude
only turns those reasons into one sentence. So its sentence can be checked against them. A summary
is faithful if it doesn't mention a rule that didn't fire, doesn't leave out one that did, doesn't
state a number (a ratio, a count, an amount) that isn't in the reasons or the transaction, and
doesn't get the same-day count wrong.

```bash
intelligence/venv/bin/python -m intelligence.eval.faithfulness --run docs/results/faithfulness-run.json
intelligence/venv/bin/python -m intelligence.eval.faithfulness --check docs/results/faithfulness-run.json
```

The first calls Claude on 200 fixed cases (every combination of the three rules, and none, 25 each)
and saves its answers; the second re-checks saved answers without calling Claude. The check is
pattern matching, not another model judging the first, and its own accuracy is measured against
summaries read by hand ([results](docs/results/faithfulness.md)).

Every summary in every run was also read by hand:

| Run | Faithful |
| --- | --- |
| Before: the old reason wording | 191/200 |
| Reasons reworded, prompt says use only the facts given | 200/200 |
| Final, also written for the account holder ($1,234.56, plain category names, dates) | 195/200 |

The first run's faults came from my wording more than from Claude: "(40 earlier)" became "$40",
and "8 transactions on that day" became "8 other transactions". Rewording the reasons fixed all
nine. The faults left in the final run are of one kind: the day's count narrowed to one kind of
transaction ("6 transportation transactions") or given an order ("your 9th transaction"), plus one
summary that leaves the same-day rule out. The final prompt reads better at the cost of those few.

The checker was tuned on the first three runs. On two runs it hadn't seen, it caught all 7 real
faults, with 5 false alarms, all one phrasing it then learned. Its first version, written before
I'd read any output, caught none.

Why it matters: recent work finds that LLM explanations of credit decisions often don't match what
actually drove them ([AlMarri et al., 2025](https://arxiv.org/abs/2510.25701)), and suggests LLMs
work better as a narrative layer over attributions that can be audited than as the explainer
([Geng et al., 2026](https://arxiv.org/abs/2602.18895)). That's this design: the rules are the
audit trail, Claude writes the sentence, and this check measures whether the sentence stays true
to them.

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
breaker and cost the row nothing) and which count against the row (retried 3 times), that a
refused question on the Ask page can't leave the breaker stuck, that an open breaker sends no
requests at all, and that the queue survives redelivered messages and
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

## Known limitations

- **The rules are simple.** Three hand-set rules, not a model: 6.8% precision on IEEE-CIS. A new
  account's amount is compared with everyone's (decision 67), which can't know that one
  customer's normal is large.
- **One instance of each service is what's been run.** The design allows more (the sync queue
  uses leases, the outbox relay an advisory lock, the consumers a Kafka group), and the queue's
  two-instance case is tested, but no multi-instance deployment has been measured. The limit on
  unknown signing-key lookups and the audit summaries are per process.
- **Some failures are recorded, not alerted.** A sync that fails 8 times is parked until the
  next webhook, and nothing alerts on it (decision 64). Only `SYNC_UPDATES_AVAILABLE` webhooks are
  acted on; an expired login (`ITEM_LOGIN_REQUIRED`) is acknowledged and ignored.
- **Background loops have no query deadline.** The webhook reply does (8 seconds). If Postgres
  stops answering, the sync workers and the outbox relay rely on TCP keepalive to notice
  (decision 65).
- **During a database stall, some audit rows are dropped** so the reply isn't delayed; stdout
  still has them (decision 65).
- **The faithfulness check is pattern matching, and runs offline.** It's measured against
  hand-read summaries, but an unusual phrasing can still fool it. It checks saved runs; it doesn't
  stop an unfaithful summary from being stored. 2.5% of summaries in the last run had a fault.
- **No sign-in.** Every route is open to anyone who can reach the ports, and every linked bank
  belongs to one demo user. CORS stops other sites' pages from reading replies, and from asking
  Claude questions (decisions 68 and 70), but they can still send requests to the ingestion
  service. The deployment puts one shared password in front of all of it (decision 77), which keeps
  strangers out but isn't accounts.
- **Not live yet.** The deployment runs in CI, not on a public address.

## Sandbox vs Production

Everything here runs against Plaid's Sandbox. Moving to Production would change:

- **Access:** Plaid has to approve Production access, and real institutions behave less neatly
  than Sandbox users. The sync was confirmed against recorded Sandbox responses
  (`user_transactions_dynamic`, decision 44), and its edge cases are tested, but not against a
  real bank.
- **Webhooks:** the deployment has a stable HTTPS address for them. Production would ideally also
  accept them only from Plaid's four published IP addresses.
- **Item lifecycle:** handle `ITEM_LOGIN_REQUIRED` and the other item webhooks by sending the user
  back through Link in update mode, instead of ignoring them.
- **Secrets:** the access-token key (`ENCRYPTION_KEY`) and API keys come from `.env` files. They'd
  move to a secrets manager, with key rotation.
- **Volume:** scale was tested by replaying IEEE-CIS and Berka through Kafka (about 750
  transactions a second with 3 consumers), not through Plaid. Production would need its own load
  test, a Kafka cluster instead of one Redpanda node, and Postgres backups kept on another machine.
- **Data:** access tokens are encrypted; transaction data isn't encrypted beyond the disk. Real
  customer data would need retention rules and access controls.
- **Explanations:** the faithfulness check would run on every summary before it's saved, with the
  rule engine's own reasons shown in place of any summary it flags.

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
| Explanation faithfulness, measured against hand labels | Done |
| CI: Go, Python and dashboard, against real Postgres and Redpanda | Done |
| React dashboard: Plaid Link, flagged transactions with their reasons | Done |
| Oracle Cloud deployment | Built and tested in CI; not live yet |

Redis was in an early design and was dropped: nothing here is slow enough to need a cache yet.

## Roadmap

Correctness came first, then proof, then real data and failure. All three phases are done:

- **Correctness:** event schema v2 with decimal amounts and currency, a correct
  `/transactions/sync` (cursor, pagination, modified and removed, restart on mutation), and a
  dead-letter topic with replay.
- **Proof:** end-to-end sync tests checked against deliberate bugs, CI against real Postgres and
  Redpanda, and a transactional outbox so a Kafka outage can't lose an event.
- **Real data and failure:** the IEEE-CIS and Berka replays, failure drills for every dependency,
  and the explanation-faithfulness check.

Considered and not built, to keep the scope to what can be measured well: cash-flow forecasting,
a merchant-name cache, a cross-item velocity rule, and k6 latency benchmarks.

## Further reading

[Getting Plaid Transactions Sync right: what I learned](docs/write-up.md) is the write-up: six
things the sync got wrong or nearly wrong, how each was found and measured, and why the Claude
explanations are checked against the rules. [docs/decisions.md](docs/decisions.md) has every
design decision with its trade-off, and [docs/results/](docs/results/) the raw drill and evaluation
results.

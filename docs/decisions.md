# Design decisions

The choices that shaped LedgerSignal, what each one costs, and when it should be revisited.
Newest decisions are added as they're made. Bugs and their fixes live in `bugs.md`; known
limits of things that work today live in `caveats.md`.

Each entry has the same parts:

- **Decision:** what we chose.
- **Why:** the reason.
- **Trade-off:** what it costs, or what we gave up.
- **Revisit when:** the signal that would make us choose differently.

The numbers are permanent IDs, so other docs can refer to "decision 15". The sections below
group them by area, so they aren't always in numeric order.

## Index

| # | Decision | Area |
|---|---|---|
| 1 | Go for ingestion, Python for intelligence | Architecture |
| 2 | Kafka is the only channel between the services | Architecture |
| 3 | Redpanda in Docker as the Kafka broker | Infrastructure |
| 4 | Partition the topic by `account_id` | Kafka |
| 5 | One shared Postgres, with per-service table ownership | Data |
| 6 | Postgres is the source of truth; the event is a trigger | Data |
| 7 | Idempotent upserts keyed on `plaid_transaction_id` | Data |
| 8 | Encrypt Plaid access tokens in the application | Security |
| 9 | Rate limit the webhook before verifying its signature | Security |
| 10 | Webhook work goes through an in-memory worker pool | Ingestion |
| 11 | Rule-based risk engine, relative to each account's history | Risk |
| 12 | Claude enrichment is best-effort and never blocks scoring | Risk |
| 13 | Natural-language queries use fixed read-only tools, not SQL | Risk |
| 14 | Migrations are embedded in the Go binary and run on startup | Infrastructure |
| 15 | Money travels as a two-decimal string | Event contract |
| 16 | One JSON Schema plus contract tests, not a schema registry | Event contract |
| 17 | Strict consumer: unknown fields are rejected | Event contract |
| 18 | `schema_version` inside every message | Event contract |
| 19 | `pending_transaction_id` is `null` when absent, not `""` | Event contract |
| 20 | The event timestamp is the transaction's date | Event contract |
| 21 | Publish to Kafka after the database write, without an outbox (for now) | Reliability |
| 22 | CI runs integration tests against a real Redpanda | CI |
| 23 | `main` is protected: pull requests, green checks, squash merge | CI |
| 24 | Pin infrastructure image versions | Infrastructure |
| 25 | Removed transactions are soft-deleted | Transactions sync |
| 26 | No foreign key on `pending_transaction_id` | Transactions sync |
| 27 | The Plaid client fetches one page; the sync logic owns the loop | Transactions sync |
| 28 | Sync order: fetch everything, apply in one DB transaction, publish, save the cursor last | Transactions sync |
| 29 | Removal events are built from the stored copy of the transaction | Transactions sync |
| 30 | Removed transactions are not re-scored; their old risk signal is kept | Risk |
| 31 | Python database tests run in a throwaway schema inside a rolled-back transaction | Testing |
| 32 | Pin direct Python dependencies and name the database driver explicitly | Infrastructure |
| 33 | A message that keeps failing goes to a dead-letter topic, and the consumer moves on | Reliability |
| 34 | Commit offsets by hand, after each message is handled (at-least-once) | Reliability |
| 35 | Retry in place 3 times with backoff; never retry an invalid message | Reliability |
| 36 | If the dead-letter topic can't be written, stop without committing | Reliability |
| 37 | Each service creates the topic it owns on startup | Kafka |
| 38 | Replay is a manual command with its own consumer group, bounded at start | Reliability |
| 39 | Risk rules only see history from before the transaction; the amount comes from the stored row | Risk |
| 40 | Backfill scores with a re-score command that clears stale Claude summaries | Risk |

---

## Architecture and infrastructure

### 1. Go for ingestion, Python for intelligence

**Decision:** Two services in two languages. Go links accounts, handles webhooks, syncs and
publishes. Python consumes events, scores risk and calls Claude.

**Why:**
- Go suits the ingestion path: goroutines for the worker pool, a single static binary, and fast cold starts.
- Python has the strongest ecosystem for the LLM and data side: the Anthropic SDK, pydantic, and later forecasting libraries.
- Splitting along that line also keeps the slow, LLM-dependent work out of the webhook path (see 2).

**Trade-off:** Two toolchains, two dependency sets, two CI jobs, and an event contract that can drift
between languages (mitigated by 16). At this project's scale, one language would work. The split is
justified by the isolation it gives the webhook path and by matching each side to its ecosystem,
not by raw performance.

**Revisit when:** the Python side stops needing Python-specific libraries, or the cost of
keeping two services in step outweighs the isolation.

### 2. Kafka is the only channel between the services

**Decision:** Go never calls Python. Go publishes one event per transaction; Python consumes them.

**Why:** Ingestion is latency-sensitive (Plaid expects a quick webhook response), while enrichment
waits on Claude. A direct call would make every webhook wait on the slowest dependency. With a
topic in between, Go's job ends at publish. If Python is slow or down, events queue and nothing
upstream breaks. Replays come for free, by resetting the consumer group's offset.

**Trade-off:**
- One more piece of infrastructure to run.
- Results are eventually consistent: a transaction is stored before it's scored.
- Failure handling moves into the consumer, which needs a dead-letter topic and careful offset commits (Phase 1, Step 3).

**Revisit when:** never for this shape of workload. It's the core of the design.

### 3. Redpanda in Docker as the Kafka broker

**Decision:** Run Redpanda locally rather than Apache Kafka, and only in Docker, never natively.

**Why:** Redpanda speaks the Kafka protocol, is one container with no ZooKeeper or KRaft setup, and
starts in seconds, including in CI. The Go and Python clients are standard Kafka clients, so
nothing is tied to Redpanda.

**Trade-off:** It isn't byte-for-byte Apache Kafka. Behaviour at the edges (configs, admin APIs)
can differ, so anything relying on Kafka-specific tuning would need checking against real Kafka.

**Revisit when:** deploying to a managed Kafka service. Only the broker address should change.

### 4. Partition the topic by `account_id`

**Decision:** Every event is keyed by `account_id`, and the producer uses a hash balancer.

**Why:** Kafka only guarantees order within a partition. Hashing by account means all of one
account's events land on the same partition, so they're processed in order. That matters
for rules that depend on an account's history, and for a pending transaction being followed by
its posted one.

**Trade-off:**
- No ordering across accounts. That's not needed today, but anything cross-account (for example, a rule spanning several items) can't rely on it.
- A very busy account makes its partition "hot".

**Revisit when:** a rule needs ordering across accounts (key by user or item instead), or one
partition's lag stands out.

### 5. One shared Postgres, with per-service table ownership

**Decision:** Both services use one database. Go writes `items` and `transactions`; Python writes
`risk_signals`; both write `audit_log`.

**Why:** It's simpler to run and lets the risk engine query an account's history directly.
Clear write ownership keeps most of the coupling problems of a shared database away.

**Trade-off:**
- Python reads Go's tables, so a Go schema change can break Python without any event-contract change.
- Both services currently connect as the same database user, so "ownership" is a convention, not something the database enforces.

**Revisit when:** adding least-privilege database users (planned), which turns the ownership rule
into real permissions. Splitting databases would only be worth it if the services were owned by
different teams.

### 6. Postgres is the source of truth; the event is a trigger

**Decision:** The risk engine looks the transaction up in Postgres by `plaid_transaction_id`
rather than relying only on the event's contents.

**Why:** Normalisation (merchant name, category) lives in Go. Re-deriving it in Python from
`raw_payload` would duplicate that logic in a second language. Go saves the row before it publishes,
so the row always exists when the event arrives.

**Trade-off:**
- One extra query per event.
- An ordering dependency: Go must commit before publishing. If that ever flips, the engine raises an error rather than scoring against nothing, which is a deliberate loud failure.

**Revisit when:** the event needs to be enough on its own, for example for a consumer with no
database access.

### 7. Idempotent upserts keyed on `plaid_transaction_id`

**Decision:** `transactions` and `risk_signals` both have a unique `plaid_transaction_id`, and every
write is an `INSERT ... ON CONFLICT DO UPDATE`.

**Why:** Plaid can deliver a webhook more than once, Kafka delivers at least once, and replays are a
feature. With upserts, processing the same thing twice gives the same result instead of a
duplicate or an error.

**Trade-off:** The last write wins, and the old values are overwritten. There's no history of how a
transaction changed over time.

**Revisit when:** history of changes matters, for example to audit why a risk score changed. That
would mean an append-only history table alongside the current-state row.

### 14. Migrations are embedded in the Go binary and run on startup

**Decision:** SQL migrations are compiled into the Go binary and applied with golang-migrate every
time the service starts.

**Why:** There's no separate migration step to forget, and the code and schema always ship together.
golang-migrate takes a Postgres advisory lock, so two instances starting at once won't both
migrate.

**Trade-off:**
- The ingestion service's database user needs permission to change the schema, which conflicts with least privilege.
- A bad migration blocks the service from starting.

**Revisit when:** adding least-privilege users or deploying more than one instance. Then
migrations become a separate deploy step with their own privileged user.

### 24. Pin infrastructure image versions

**Decision:** The Redpanda image is pinned to `v26.2.2` instead of `latest`.

**Why:** `latest` can change between two runs with no code change, and CI uses the same compose
file. A pinned version means a failure points at our code, not at a silent upgrade.

**Trade-off:** Upgrades become a deliberate change that someone has to make.

**Revisit when:** a newer version has a fix or feature we need. Bump it in one commit, with CI
green.

---

## Security

### 8. Encrypt Plaid access tokens in the application

**Decision:** Access tokens are encrypted with AES-256-GCM in Go before they reach Postgres. The
Python ORM has no mapping for that column at all.

**Why:** An access token is a standing credential to someone's bank data. Encrypting in the
application means a database dump, backup or SQL-injection read doesn't expose usable tokens.
Leaving the column out of Python's model means Python can't leak a field it was never told about.
GCM also detects tampering, not just reading.

**Trade-off:** The key comes from an environment variable, so whoever has the key and the database
has the tokens. There's no key rotation yet.

**Revisit when:** deploying. The key should move to a secrets manager or KMS, with a versioned key ID
stored next to each ciphertext so it can be rotated.

### 9. Rate limit the webhook before verifying its signature

**Decision:** The token-bucket rate limiter (a burst of 10, refilling at 2 per second) runs before
JWT signature verification, on the webhook route only. Rejections are written to `audit_log`.

**Why:** Verification costs a key fetch and a JWT check. Limiting first means a flood is dropped
cheaply before it costs anything or reaches the worker queue.

**Trade-off:**
- A genuine burst from Plaid above the limit would be rejected. Plaid retries, so it's delayed, not lost.
- The limit is per process, so several instances would each allow their own burst.

**Revisit when:** running more than one instance (move the limit to a shared store or the load
balancer), or if real Plaid traffic gets rejected.

---

## Ingestion and risk

### 10. Webhook work goes through an in-memory worker pool

**Decision:** The webhook handler queues a job on a buffered Go channel and returns `200`
immediately. A fixed pool of goroutines runs the syncs, retrying with exponential backoff.

**Why:** Plaid expects a fast response. Doing the sync inside the request would tie the response
time to Plaid's API, the database and Kafka. Retries with backoff cover temporary failures in any of
them.

**Trade-off:** The queue lives in memory. If the process dies with jobs waiting, they're gone. The
next webhook or a manual sync recovers the data (the sync cursor makes that safe), but nothing
records that a job was lost.

**Revisit when:** lost jobs matter. A durable queue (a jobs table, or a Kafka topic) would fix it.

### 11. Rule-based risk engine, relative to each account's history

**Decision:** Three explainable rules, judged against the account's own past rather than global
thresholds:
- a large amount (5x or 3x the account's average)
- a burst of transactions on the same day
- a first-ever category

**Why:** There are no labels to train on, since Sandbox has no ground truth. Rules can be explained,
tested and reviewed, and every flag comes with its reasons. Judging against the account's own
history avoids treating a $2,000 rent payment as unusual for everyone.

**Trade-off:**
- The thresholds and weights are hand-picked, not learned.
- A new account has little history, so its average is noisy (the cold-start problem).
- The false-positive rate hasn't been measured yet.

**Revisit when:** labelled data exists (the fixturebank personas plan provides it). Measure
precision and false-positive rate first, then consider learned weights.

### 12. Claude enrichment is best-effort and never blocks scoring

**Decision:** The rule engine's score is stored regardless. Claude's plain-English summary and income
classification are added on top. If the API errors, or there's no API key, enrichment returns nothing
and processing continues.

**Why:** The score must not depend on an external API being up. Making the key optional also allows
bulk testing without paying per transaction.

**Trade-off:**
- Summaries can be missing, and nothing retries them later.
- The summary isn't yet checked against the rules that actually fired, so it could cite a reason the engine never gave. A faithfulness eval is planned.

**Revisit when:** the faithfulness eval is built, or missing summaries become a user-facing problem.

### 13. Natural-language queries use fixed read-only tools, not SQL

**Decision:** `/query` gives Claude a fixed set of read-only query functions (tool use) and caps the
loop at 5 rounds. Claude never sees or writes SQL.

**Why:** It removes SQL injection by the model and accidental writes completely, keeps queries
predictable, and the same functions back the MCP server.

**Trade-off:** It can only answer questions the tools cover. A new kind of question means writing a
new tool.

**Revisit when:** users regularly ask questions the tools can't answer.

---

## Event contract (Phase 1)

### 15. Money travels as a two-decimal string

**Decision:** The event's `amount` is a string such as `"42.10"`, with a separate `currency`. Go
converts Plaid's `float64` exactly once, at the boundary, using `shopspring/decimal`. Python
parses it as `Decimal`, and a validator rejects numbers outright.

**Why:** Floats can't store most decimal amounts exactly (`0.1 + 0.2 = 0.30000000000000004`), and
the errors build up in sums and averages. A string carries the exact value, matches Postgres
`NUMERIC(12,2)`, and is readable in logs.

**Trade-off:**
- Every consumer has to parse the string. A JavaScript consumer must not run it through `Number()`.
- The alternative, integer minor units (`4210` cents), is equally exact but needs a per-currency exponent: JPY has 0 decimal places and BHD has 3.
- We still start from Plaid's `float64`. Rounding to 2 places at the boundary is correct for the currencies Plaid returns, but it's a conversion, not a lossless pass-through.

**Revisit when:** supporting currencies that don't use 2 decimal places. Then switch to minor units
plus an exponent.

### 16. One JSON Schema plus contract tests, not a schema registry

**Decision:** `schemas/normalized_transaction_event.v2.json` is the single definition. Go and Python
each test their model against it and against one shared fixture.

**Why:** It catches drift between the languages in CI, with no extra infrastructure. The Python test
also checks that the model's field names exactly equal the schema's properties.

**Trade-off:**
- Nothing enforces the schema at runtime, on the wire. It only holds as long as the tests run.
- There's no automatic check that a new version is compatible with the old one.

**Revisit when:** more producers or consumers appear, or more teams own them. A schema registry
(Avro or Protobuf) adds runtime enforcement and compatibility rules.

### 17. Strict consumer: unknown fields are rejected

**Decision:** The schema has `additionalProperties: false`, and the pydantic model uses
`extra="forbid"`.

**Why:** A misspelt or leftover field, such as the old `normalized_amount`, fails loudly instead of
being silently ignored.

**Trade-off:** Adding a field needs the consumer deployed first, then the producer. A "tolerant
reader" that ignores unknown fields would allow either order but would hide mistakes.

**Revisit when:** independent deploys of producer and consumer become routine. Then relax to
ignoring unknown fields, and rely on `schema_version` for breaking changes.

### 18. `schema_version` inside every message

**Decision:** Every event carries `"schema_version": 2`.

**Why:** Old v1 messages are still on the topic. The version lets a consumer recognise what it's
reading and route anything it can't handle (to the dead-letter topic, from Step 3) instead of
guessing.

**Trade-off:** It adds a few bytes per message, and a version number only helps if consumers act on it.

### 19. `pending_transaction_id` is `null` when absent, not `""`

**Decision:** The Go field is a `*string`, so a missing value is sent as JSON `null`. The schema
allows `string` or `null`.

**Why:** An empty string and "no value" are different things. `null` can't be mistaken for an ID.

**Trade-off:** Go code must check for `nil` before dereferencing.

### 20. The event timestamp is the transaction's date

**Decision:** `timestamp` is when the transaction happened, not when the event was published.

**Why:** Risk rules (same-day velocity, history) care about when money moved. Publish time is
already recorded by Kafka on every message.

**Trade-off:** Plaid's `date` has no time of day, so the timestamp is midnight UTC. Sorting by time
within a single day means nothing.

**Revisit when:** using Plaid's `datetime` field where the bank provides one.

### 21. Publish to Kafka after the database write, without an outbox (for now)

**Decision:** Go commits the transaction to Postgres, then publishes the event. If publishing fails,
the worker retries the whole sync.

**Why:** It's simple, and upserts make the retry safe.

**Trade-off:** This is the dual-write problem. If the process crashes after the commit but before the
publish, the database is right but Python never hears about the change, and nothing records that an
event is missing.

**Revisit when:** Phase 2. Use a transactional outbox: write the event to an `outbox` table in the
same database transaction, and have a relay publish from that table.

**Update, Phase 1 Step 2:** with the sync cursor in place, this gap is much smaller. See decision 28.
The cursor is saved only *after* every event is published, so a crash between the commit and the
publish leaves the old cursor in place. The retry fetches the same changes again and republishes
them. The cost is an extra Plaid call and possible duplicate events, never a lost one. The outbox
is still the cleaner fix, because it doesn't depend on Plaid returning the same changes twice.

---

## CI and workflow (Phase 1)

### 22. CI runs integration tests against a real Redpanda

**Decision:** CI starts Redpanda with the same `docker-compose.yml` used locally. The Kafka tests
create their own 3-partition topic, and in CI (`CI=true`) a missing broker fails the run instead of
skipping.

**Why:**
- A skipped test looks green while testing nothing.
- Using the same compose file means CI and laptops can't drift apart.
- With only one partition, the partitioning test would pass even if partitioning were broken.

**Trade-off:** The Go job takes about 40 seconds instead of about 15, and depends on Docker being
available on the runner.

### 23. `main` is protected: pull requests, green checks, squash merge

**Decision:** A ruleset on `main` requires:
- a pull request
- all three CI checks passing
- squash merge only, with a linear history
- no force pushes or deletion

Required approvals are set to 0.

**Why:** A broken build reached `main` once, because the full test suite wasn't run before merging
(see `bugs.md`). With this rule, a red build can't be merged at all. Squash merging keeps one commit
per change.

**Trade-off:**
- Even small fixes need a branch and a pull request.
- Zero approvals means no second reviewer. This is a solo project, and GitHub doesn't allow approving your own pull request.

**Revisit when:** a second contributor joins. Then require 1 approval.

---

## Transactions sync (Phase 1, Step 2)

### 25. Removed transactions are soft-deleted

**Decision:** When Plaid lists a transaction in `removed`, we set `transactions.removed_at` instead of
deleting the row.

**Why:** A `risk_signals` row points at each transaction. Deleting would leave that pointing at nothing, and it would erase history: "this was pending, then disappeared". Marking keeps the audit trail, and queries just add `WHERE removed_at IS NULL`. This is called a soft delete.

**Trade-off:**
- Every read of live data must remember the filter. Forgetting it double-counts pending and posted transactions. Tests need to cover the queries that compute totals and averages.
- Removed rows keep taking up space.

**Revisit when:** the number of removed rows is large enough to matter. Then archive them, or add a
partial index on live rows.

### 26. No foreign key on `pending_transaction_id`

**Decision:** `transactions.pending_transaction_id` is a plain text column, with no reference to
`transactions(plaid_transaction_id)`.

**Why:** We may never have stored the pending transaction. For example, if a coffee was pending and posted between two syncs, we only ever see the posted one. A foreign key would then reject a perfectly valid row.

**Trade-off:** The database can't guarantee the link points at a real row. Code that follows it must
handle "not found".

### 27. The Plaid client fetches one page; the sync logic owns the loop

**Decision:** `plaidclient.SyncTransactionsPage` makes exactly one `/transactions/sync` call and
returns everything in it: `added`, `modified`, `removed`, `next_cursor` and `has_more`. Looping over
pages, restarting after a mutation, and saving the cursor all live in the sync logic that calls it.
Plaid's `TRANSACTIONS_SYNC_MUTATION_DURING_PAGINATION` error becomes a Go sentinel error,
`ErrSyncMutation`, that callers check with `errors.Is`. Each request asks for 500 transactions, the
largest page Plaid allows.

**Why:**
- The client stays a thin, easily tested wrapper around one HTTP call.
- The rules that matter ("restart from the original cursor", "save the cursor last") sit in one place, where they can be tested with scripted fake pages.
- Callers never have to parse Plaid's error JSON.
- Removed transactions are kept as Plaid's full `RemovedTransaction`, not just their IDs, because the Kafka event for a removal still needs the `account_id` as its key.

**Trade-off:** A larger page size means more memory per call, and a longer gap between saves on a
first sync.

**Revisit when:** a single item's history is big enough that holding all of its pages in memory at
once becomes a problem.

### 28. Sync order: fetch everything, apply in one DB transaction, publish, save the cursor last

**Decision:** `SyncItemTransactions` runs four steps in a fixed order:
1. Fetch every page since the saved cursor. If Plaid reports a mutation, restart from the original cursor, at most 3 times.
2. Apply all the changes in one Postgres transaction: added, then modified, then removed.
3. Publish one Kafka event per change.
4. Save the new cursor.

**Why:**
- **Cursor last:** a failure at any earlier step leaves the old cursor, so the worker's retry fetches the same changes again. Re-applying them is harmless, because saves are upserts and a removal keeps its first timestamp. Nothing is lost; the worst case is a duplicate event, and consumers are idempotent.
- **One database transaction:** readers never see half a sync. For pending → posted, the posted transaction is added and the pending one removed in the same commit, so there's no moment where both count towards a total.
- **Fetch everything before writing anything:** a mutation mid-pagination means throwing pages away, and that's only easy if nothing has been written yet.
- **Added, then modified, then removed:** a transaction added and then removed within one sync ends up removed.

**Trade-off:**
- Every page of a sync is held in memory before anything is written. That's fine for normal incremental syncs; a first sync of a very long history is the largest case.
- The cursor isn't saved in the same database transaction as the changes. That's deliberate: it has to wait until after publishing.
- A failure after the commit means the retry re-fetches from Plaid.

**Revisit when:** first syncs get big enough for memory to matter (then apply and publish page by
page, still saving the cursor only at the end), or when the outbox arrives (decision 21).

### 29. Removal events are built from the stored copy of the transaction

**Decision:** Plaid's `removed` list only gives a transaction ID and account ID. To publish a
`removed` event that still matches the schema (amount, currency, date and so on), the
`UPDATE ... RETURNING raw_payload` that marks the row removed also hands back the stored Plaid
transaction, and the event is built from that. If we never stored the transaction, no event is
published.

**Why:** It needs no schema change. Every event type has the same shape, so consumers handle them
the same way. It also costs no extra query.

**Trade-off:** A removal event carries the last version we stored, not anything new from Plaid.
That's correct, because there is nothing newer: the transaction is gone.

### 30. Removed transactions are not re-scored; their old risk signal is kept

**Decision:** The consumer skips `removed` events without scoring them. The transaction's existing
`risk_signals` row stays. Every Python rule and query filters transactions with `is_live()`
(`removed_at IS NULL`), so removed transactions and their signals disappear from the risk engine's
history, totals, the dashboard and the MCP tools.

**Why:** There's nothing to score, because the transaction no longer exists. Keeping the old signal
preserves the history ("this pending charge was flagged HIGH before it posted"). Putting the filter in
one helper, `is_live()`, makes it hard to forget in a new query.

**Trade-off:**
- Every new query has to remember `is_live()`. Tests cover the existing ones; a future query could still miss it.
- For an outer join (`list_accounts`), the condition has to go in the `JOIN ... ON`, not in `WHERE`. A `WHERE` would silently drop items whose transactions were all removed.

**Revisit when:** reads get complicated enough to justify a database view of live transactions that
queries use instead of the table.

### 31. Python database tests run in a throwaway schema inside a rolled-back transaction

**Decision:** The `db_session` fixture opens a transaction on the real Postgres, creates a schema
with a random name, sets `search_path` to it, creates the tables from the SQLAlchemy models, and
rolls everything back at the end. CI starts Postgres from the same `docker-compose.yml`. A missing
database skips the tests on a laptop but fails them in CI.

**Why:**
- The bugs this guards against are SQL bugs (a missing filter, a `WHERE` versus `ON` on an outer join), so the tests need a real Postgres.
  - Mocks can't catch them.
  - SQLite behaves differently from Postgres.
- The random schema means tests never see or change the dev database's data, even when run against it.
- Postgres DDL is transactional, so the rollback even removes the tables. Nothing is left behind.

**Trade-off:**
- The tables come from the Python models, not from Go's migrations, so the test schema can drift from the real one. It has no foreign keys, for example.
- The Python CI job now needs Docker and takes longer.

**Revisit when:** the schemas drift in a way that matters. Then run Go's migrations into the test
schema instead of `create_all`.

### 32. Pin direct Python dependencies and name the database driver explicitly

**Decision:** `intelligence/requirements.txt` pins every direct dependency with `==`, at the
versions tested locally. Database URLs name the driver: `postgresql+psycopg2://`, not
`postgresql://`.

**Why:** CI installed SQLAlchemy 2.1 while the laptop had 2.0. In 2.1 a bare `postgresql://` URL
means the `psycopg` (v3) driver, which isn't installed, so CI failed on import (see `bugs.md`).
- Pinning makes CI test exactly what runs locally.
- An explicit driver means the URL can't change meaning in a future SQLAlchemy release.

This reverses the earlier "unpinned" choice. That was made to work around a build failure on
Python 3.14, which is no longer a problem because the pinned versions all have 3.14 wheels.

**Trade-off:**
- Upgrades are now manual: change a pin, run the tests, commit.
- Only *direct* dependencies are pinned. Transitive ones can still drift between installs.

**Revisit when:** a transitive dependency causes a difference between CI and a laptop. Then move
to a full lock file (pip-tools `requirements.lock` or uv).

## Failure handling (Phase 1, Step 3)

### 33. A message that keeps failing goes to a dead-letter topic, and the consumer moves on

**Decision:** When a message can't be parsed, or still fails after its retries, the consumer copies
it to `normalized-transactions.dlq` and carries on with the next message. The copy keeps the
original key and value bytes, plus headers: `dlq.reason` (`invalid_message` or
`processing_failed`), `dlq.error`, `dlq.attempts`, the original topic, partition and offset, and
`dlq.failed_at`.

**Why:**
- Before this, a failed message was logged and lost. Now nothing is dropped: every message is processed, skipped on purpose (`removed`), or parked where it can be inspected and replayed.
- The alternative, stopping the partition until the message succeeds, lets one bad message block every account on that partition. A poison message would stop scoring entirely.
- The original bytes are kept untouched, so the DLQ copy is exactly what Go sent, and the headers say where to find the original.

**Trade-off:**
- Ordering for that account is broken. Later events for the same account are processed before the dead-lettered one.
- A replayed event can be older than what's already been scored. Scoring uses the event's `amount`, so replaying a stale `added` after a newer `modified` would score the old amount. *(Fixed by decision 39: scoring now reads the stored row.)*

**Revisit when:** ordering per account matters for correctness. Options: score from the current
database row instead of the event (then any replay is harmless), or park every later event for
the same key behind the failed one.

### 34. Commit offsets by hand, after each message is handled (at-least-once)

**Decision:** `enable_auto_commit=False`. The consumer commits a message's offset only after it was
processed, skipped, or written to the DLQ.

**Why:**
- Auto-commit commits on a timer, whether or not the message was handled. A crash just after an auto-commit loses every message read since.
- Committing after handling means a crash causes a re-read, never a loss.
- Re-reads are safe because the risk signal write is an idempotent upsert (decision 7).

**Trade-off:**
- Messages can be processed twice (at-least-once, not exactly-once).
- One commit per message is an extra round trip to the broker. Fine at this volume.

**Revisit when:** throughput matters. Then commit every N messages or every few seconds, still only
offsets that have been handled.

### 35. Retry in place 3 times with backoff; never retry an invalid message

**Decision:** A processing failure is retried in the consumer, up to 3 attempts in all, waiting 1s
then 2s. A message that can't be parsed or fails the v2 contract goes straight to the DLQ with
`attempts=0`.

**Why:**
- Most processing failures are short: a database restart, a dropped connection. A few seconds of retry rides them out without filling the DLQ.
- Invalid bytes fail the same way every time, so retrying them only adds delay.

**Trade-off:**
- While a message is being retried, its partition waits, up to about 3 seconds.
- Every exception is retried, including ones that can never succeed, such as a transaction row that doesn't exist.
- An outage longer than a few seconds sends everything in that window to the DLQ, and it has to be replayed.

**Revisit when:** outages last longer than the retry window. Then add retry topics with longer
delays (for example `.retry.1m`, `.retry.10m`), and split errors into retryable and permanent.

### 36. If the dead-letter topic can't be written, stop without committing

**Decision:** If sending to the DLQ fails, the consumer raises, doesn't commit, and stops. The app
logs it at `CRITICAL`, and `/health` returns 503 with the error.

**Why:**
- Committing would lose the message: it was neither processed nor parked.
- Stopping keeps the offset where it was, so the message is read again after a restart.
- Before the 503, the consumer was a background task in the web process. If it died, the web server kept answering `200 ok` and nobody would know.

**Trade-off:** One unreachable broker stops all scoring. Something has to restart the process; in
local dev, that's a person.

**Revisit when:** this runs under an orchestrator. Point its health check at `/health` so it
restarts the process automatically.

### 37. Each service creates the topic it owns on startup

**Decision:** The Go service creates `normalized-transactions` with 3 partitions on startup
(`EnsureTopic`). The Python service creates `normalized-transactions.dlq` with 1 partition. If a
topic already exists, it's left as it is.

**Why:**
- The real topic had been recreated by hand with 1 partition after a broker reset, unlike what `docs/kafka.md` said. Creating it in code means the partition count is written down and applied.
- Each topic is created by the service that writes to it, the same way each service owns its own tables (decision 5).
- The DLQ gets 1 partition because it's low volume, and one partition keeps it in the order things failed.

**Trade-off:**
- An existing topic isn't changed. If it has the wrong partition count, startup doesn't notice or fix it.
- Adding partitions to an existing topic changes which partition each key goes to. Old and new events for one account can end up on different partitions. That was acceptable here because the consumer had read everything before the change.

**Revisit when:** there's more than one environment. Then manage topics as configuration (for
example Terraform or a startup check that fails on a mismatch), not just "create if missing".

### 38. Replay is a manual command with its own consumer group, bounded at start

**Decision:** `python -m intelligence.replay_dlq [--dry-run] [--limit N]` reads the DLQ with the
`intelligence-dlq-replay` consumer group. It only reads up to where the DLQ ended when the command
started. For each message it re-publishes the original key and value to the main topic, waits for
the broker to confirm, then commits.

**Why:**
- Replay should happen after a person has fixed the cause, so it's a command, not something automatic.
- Its own consumer group remembers what's been replayed, so running it twice doesn't replay twice.
- Stopping at the starting end offset means a message that fails again and lands back in the DLQ isn't picked up again in the same run. No loop.
- Publish, then commit: a crash in between replays a message twice, which is safe (decision 34).
- `--dry-run` shows what would happen and changes nothing.

**Trade-off:**
- All or nothing by position. It can't replay only one `dlq.reason`, or skip a single message.
- A message that's still broken simply goes back to the DLQ.

**Revisit when:** the DLQ holds a mix of causes and only some are fixed. Then add a filter by
reason, or by original offset.

## Risk scoring (Phase 1, follow-up)

### 39. Risk rules only see history from before the transaction; the amount comes from the stored row

**Decision:**
- The average-amount and new-category rules count only the account's live transactions dated strictly before the one being scored.
- The velocity rule still counts the whole day.
- The amount comes from the `transactions` row, not the Kafka event.

**Why:**
- A failure drill showed scores drifting. Two transactions scored HIGH in the morning came back MEDIUM and LOW that afternoon, because later syncs had added transactions dated after them. The rules were looking at the future.
- Measured on the dev data, 360 of 2,638 stored scores (13.6%) differed from a point-in-time score, and 90 had the wrong level, in both directions.
- A score should be a function of what was known on the transaction's date. Then re-scoring, re-seeding and replaying from the DLQ all give the same answer, and a future backtest can be trusted.
- Reading the amount from the row follows decision 6 (Postgres is the source of truth, the event is a trigger). It means a stale event replayed after a newer change can't score an old amount.

**Trade-off:**
- Plaid gives a date, not a time, so two transactions on the same day can't see each other. A huge purchase doesn't raise the average for a same-day one, and two same-day purchases in a new category are both "first".
- Velocity counts the whole day, so it can still change if a late-arriving transaction is dated the same day. That's information from the same day, not the future.
- Scores already stored were computed the old way, so they had to be backfilled (decision 40).

**Revisit when:** transactions carry a reliable time (Plaid's `datetime` is often null in
Sandbox). Then order by time instead of date.

### 40. Backfill scores with a re-score command that clears stale Claude summaries

**Decision:** `python -m intelligence.rescore [--dry-run]` re-scores every live transaction with
the current rules. A row whose score, level and reasons already match is left alone, including
its `updated_at`. A row that differs gets the new score, level and reasons, and its
`risk_summary` is cleared. `income_classification` is kept. Removed transactions are skipped.
Everything happens in one database transaction.

**Why:**
- Decision 39 changed 551 stored rows (90 levels). Leaving them meant the dashboard showed scores the rules no longer produce.
- A command rather than a one-off SQL update, because rules will change again. A rule change and the backfill of the data it produced should ship together, with a dry run and tests.
- The summary is Claude's explanation of the old reasons, so after a change it can contradict the reasons shown next to it. No summary is better than a wrong one.
- Re-scoring through the consumer instead would have regenerated summaries, but enrichment is off locally, so it would have cleared all 964 summaries, not just the 201 stale ones.
- Income classification describes the transaction, not its risk, so it stays valid.
- One transaction: a crash leaves nothing half-applied. Skipping unchanged rows makes it idempotent and keeps `updated_at` meaningful.

**Trade-off:**
- 201 flagged transactions have no summary until enrichment runs again, which costs one Claude call each.
- It loads every signal in one pass and one transaction. Fine for thousands of rows, but not for millions.

**Revisit when:** the table is large (then batch by account and commit per batch), or summaries
matter for a demo (then add an option to re-enrich only the cleared rows).


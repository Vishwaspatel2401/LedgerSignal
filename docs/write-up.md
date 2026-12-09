# Getting Plaid Transactions Sync right: what I learned

LedgerSignal pulls bank transactions from Plaid's Sandbox, scores them for risk and explains the
scores in plain English. A Go service does everything Plaid touches; a Python service scores and
calls Claude; Kafka sits between them; Postgres is the record. Most of the hard parts turned out
to be in the first step: getting the transactions in, exactly once, in the right state, while
things fail. This is what that took, in the order I learned it. Every number here was measured;
the details are in [decisions.md](decisions.md) and [results/](results/).

## The contract

`/transactions/sync` looks simple: send a cursor, get back what changed since it. The details are
where it goes wrong:

- A response can be one page of several (`has_more`), and the cursor to save is the last page's.
- Changes come in three lists: `added`, `modified` and `removed`. A pending transaction that posts
  arrives as a *new* transaction, with the pending one in `removed`.
- If the data changes while you page, Plaid returns `TRANSACTIONS_SYNC_MUTATION_DURING_PAGINATION`
  and you start again from the cursor you began with, not the last one.
- Plaid tells you to sync with a webhook. It waits 10 seconds for a reply, retries failures and
  timeouts for up to 24 hours, never retries most 4xx, and may deliver duplicates or deliver them
  out of order.

## 1. The first version only read `added`

It sent no cursor, read only `added`, and ignored `has_more`. Every sync downloaded the whole
history again, corrections were never applied, removed transactions stayed forever, and anything
past the first page was dropped. The visible symptom: a $4.50 pending coffee that posted was
counted twice, $9.00.

Nothing looked wrong, because the Sandbox user I tested with never modifies or removes anything.
The fix was the contract above, in order: fetch every page, restart from the original cursor on a
mutation, apply everything in one database transaction, and save the cursor last, so a crash means
a retry, never a gap. A fresh item then synced 50 transactions once, and 0 after that, where it
had returned all 50 every time.

**Lesson:** read the API's contract, not just its happy-path output. A sandbox that never produces
an input can't show you the bug that input causes.

## 2. Test against what Plaid sends, not what you think it sends

Thirteen end-to-end scenarios run the real sync against real Postgres and Kafka with scripted
Plaid pages: several pages, a mutation mid-page, pending to posted with a different amount,
removed, modified, duplicates. Each checks the stored rows, the cursor and the events. To check
the tests and not just the code, I put five deliberate bugs into the sync, one at a time; the
tests caught all five.

Scripted pages only prove the code matches my reading of the docs. So a tool records real
Sandbox responses, and CI replays them through the real sync on every run. Recording them was its
own lesson: Plaid reported the history complete while the first sync returned nothing, and a
refresh sometimes took effect in seconds and sometimes not for minutes. The tool stopped trusting
the status and waits for the data itself, with retries and a limit. The recording now has 15
pending transactions posting, and the test refuses to pass on one without them.

**Lesson:** a status flag is what the provider thinks happened. Wait for the thing you need.

## 3. Saving the data and publishing it are one promise

The sync used to write to Postgres and then publish to Kafka. If Kafka was down, the sync failed,
was retried 3 times, and then dropped; its events only went out when the item's next webhook came,
which for a quiet account could be days.

Now the sync writes its events to an `outbox` table in the same transaction as the transactions
and the cursor, and a relay publishes them under an advisory lock, in order. In a drill I stopped
Kafka mid-sync: the sync still succeeded, 18 events waited, and about 6 seconds after Kafka came
back all 18 were published in order.

**Lesson:** if two things must both happen, put the second one in the same transaction as the
first, as a row, and act on it from there.

## 4. Two syncs of the same item

Plaid sends a sync webhook whenever data lands, so two arrive close together all the time. I wrote
a test where they see different data: sync A asks first and its answer is slow, the transaction
posts, sync B asks and commits, then A's older answer commits over it. The pending transaction
that had posted came back, the total read 20.00 instead of 10.00, and the cursor went backwards.

The cursor update is now a compare-and-swap at the start of the transaction: it only moves if it's
still the one this sync started from. A stale sync rolls back before writing anything and syncs
again.

**Lesson:** a concurrency test where both sides see the same data only proves they agree. Force
them to disagree and finish in the wrong order.

## 5. A 200 is a promise

Webhook work used to wait in an in-memory queue. A drill sent 30 webhooks, got 30 replies of 200,
and killed the process half a second later: 0 of 30 items were ever synced, because Plaid had its
200 and would never resend. Now the webhook writes a row to a `sync_requests` table before
answering, and workers claim rows with `FOR UPDATE SKIP LOCKED` and a lease they renew. Same drill:
30 of 30 synced after the restart. One row per item also folded duplicates into one sync and kept
one sync per item at a time, across instances.

**Lesson:** acknowledge only once the work is somewhere that survives a crash. It's the outbox
again, the other way round.

## 6. Plaid waits 10 seconds

The webhook endpoint had a shared rate limiter in front of it. A drill showed it was the weak
point: forgeries used up its tokens, and 13 of 20 genuine webhooks were refused. It came out, in
favour of limits that only cost an attacker: a body cap, server timeouts, a limit only on lookups
of signing keys we haven't seen, and replies that tell Plaid whether to retry (503 when we couldn't
check a signature; 401 only for a forgery, which Plaid never retries).

Then I put a proxy between the service and Postgres and made it slow, stuck, silent and refusing.
Nothing was lost, but when Postgres stopped answering, no webhook got a reply inside Plaid's 10
seconds; it only worked because Plaid hangs up. Everything that decides the reply now has an
8-second budget, answered with a 503 when it runs out, and the audit write has its own second, so
a slow audit row can't turn a recorded sync into a duplicate delivery.

**Lesson:** if the caller has a timeout, the server needs a shorter one, and only the work that
decides the answer belongs inside it.

## Explanations: the rules decide, Claude tells

The scores come from three rules (an amount large for this account, many transactions in a day, a
first purchase in a category), and each rule that fires writes its reason. Claude never scores;
it turns the reasons into one sentence, after the score is saved, so a slow Claude costs a summary,
not a score.

That design follows a worry in recent research. An ICML 2026 position paper argues that today's
explanation methods can't meet regulators' requirements for LLM-based financial systems, and that
deployment should be limited to what can actually be explained
([Guo, Wu and Yiu](https://icml.cc/virtual/2026/poster/67240)). On credit-risk data, LLMs' own
explanations often disagree with SHAP attributions
([AlMarri et al., 2025](https://arxiv.org/abs/2510.25701)), and they do better as a narrative
layer over attributions that can be audited than as the explainer
([Geng et al., 2026](https://arxiv.org/abs/2602.18895)).

Here the rules are the audit trail, so Claude's sentence can be checked against them: does it
mention a rule that didn't fire, leave one out, or state a number that isn't there?
Each of the 200 test summaries, in every run, I also read myself.

The first run was 191 of 200 faithful, and the faults were mostly mine. A reason ending "(40
earlier)" came back as "an average outgoing transaction of $40". A reason with a bare count of the
day's transactions came back as "8 other transactions", or "the 10th transaction that day", which
nobody knows. I reworded the reasons ("the average of this account's 40 earlier outgoing
transactions", "8 transactions on that day, this one included") and told Claude to use only the
facts given. Next run: 200 of 200.

That version read like a log line: raw amounts, `GENERAL_MERCHANDISE`. Asking for summaries written
to the account holder fixed that and brought a few faults back, all one kind: "10 transfer out
transactions" when the 10 were all of the day's transactions. The final prompt is at 195 of 200.
It also broke something else, because income classification comes from the same call: an interest
payment went from "other" to "transfer", 10 times out of 10. Defining the five income classes
fixed it.

The automatic check is regular expressions, not a second model, so its mistakes are visible. Its
first version, written before I'd read any output, caught none of the nine real faults and flagged
29 good summaries. Tuned on three runs, then measured on two it hadn't seen, it caught all seven
faults there, with five false alarms. Measuring the measurer was most of the work.

Measuring Claude paid off before, too: the first run of the income-classification suite scored 0%,
because Claude wrapped its JSON in a code fence and the parse error was caught and ignored. The
feature had been silently doing nothing since it shipped. After the fix: 90% overall, 100% on real
Sandbox transactions.

## What I'd tell someone starting

- Read the provider's contract end to end before writing the happy path.
- Write the state you care about (the event, the sync request) to the database before you
  acknowledge anything, and act on it from there.
- Test concurrency by forcing the bad ordering, and test your tests by breaking the code on
  purpose.
- Run drills against the real binary: kill it, stop its dependencies, slow them down. Every drill
  here found something the unit tests didn't.
- Measure anything an LLM produces against something you can check.

## What's still open

The rules are simple (7.1% precision on real fraud labels), only one instance of each service has
been run, nothing alerts on a sync that keeps failing, and nothing is deployed. The full list, and
what would change in Production, is in the [README](../Readme.md#known-limitations).

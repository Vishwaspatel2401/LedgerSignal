# Explanation faithfulness

Does Claude's one-sentence risk summary say only what the rule engine found? Each rule that fires
writes a reason; Claude turns the reasons into a sentence. A summary is unfaithful if it mentions a
rule that didn't fire, leaves out one that did, states a number that isn't in the inputs, or gets
the same-day count wrong.

200 fixed cases: every combination of the three rules, and none, 25 each, built with the risk
engine's own reason functions (`intelligence/eval/faithfulness.py`, decision 66). Model:
`claude-haiku-4-5-20251001`. Every summary in every run below was read by hand; the labels are in
[faithfulness-labels.json](faithfulness-labels.json).

```bash
intelligence/venv/bin/python -m intelligence.eval.faithfulness --run docs/results/faithfulness-run.json
intelligence/venv/bin/python -m intelligence.eval.faithfulness --check docs/results/faithfulness-run.json
```

## Result, with the prompt that ships

**195 of 200 faithful (97.5%), read by hand.** No invented rules and no wrong numbers. One summary
left out a rule. Four got the same-day count wrong. The checker flags exactly those five.

| Fault | Count | Example |
| --- | --- | --- |
| Invented a rule | 0 | |
| Left a rule out | 1 | an amount-and-same-day case that never mentions the 8 transactions that day |
| Wrong number | 0 | |
| Same-day count narrowed to one kind | 3 | "your account had 6 transportation transactions on 2026-08-12" (the 6 are all of that day's transactions) |
| Same-day order invented | 1 | "it was your 9th transaction that day" (the engine doesn't know the order) |

## How it got there

| Run | What changed | Faithful (by hand) | File |
| --- | --- | --- | --- |
| Before | the prompt and reason wording as they were | 191/200 (95.5%) | [before](faithfulness-before.json) |
| After | reasons reworded; prompt says use only the facts given | 200/200 (100%) | [after](faithfulness-after.json) |
| Formatting | prompt also asks for $1,234.56 and plain category names | 197/200 (98.5%) | [formatting](faithfulness-formatting.json) |
| Dates | amount sent with cents; the date, never "today" | 198/200 (99.0%) | [dates](faithfulness-dates.json) |
| Ships | summary rules scoped to the summary; income classes defined | 195/200 (97.5%) | [run](faithfulness-run.json) |

**Before to after** fixed every fault in the first run, all nine, and they had two causes:

- The old reasons were easy to misread. "Amount is 8.9x this account's average outgoing transaction
  (40 earlier)" became "an average outgoing transaction of $40": the count read as dollars. "8
  transactions for this account on 2026-05-30" became "8 other transactions" or "already 10
  transactions" five times (the count includes this one), and "the 10th transaction on the same
  day" twice. The reasons now say "the average of this account's 40 earlier outgoing transactions"
  and "8 transactions for this account on 2026-05-30, this one included".
- Claude added details. "The first time this account has made a transfer out through Venmo": the
  rule is about the category, not the merchant. The prompt now says to use only the facts and
  numbers given, and not to add order, merchant, or averages worked out from them.

**Why "after" didn't ship.** It was written for a developer: 40 of its summaries showed raw amounts
("2085.68") and 89 had category codes ("GENERAL_MERCHANDISE"). Asking for money as $1,234.56 and
plain category names fixed that (0 and 0 in the final run), and its replies started saying
"today", 25 times, which is wrong once the summary is read on another day. Each fix brought back a
few faults: Claude, writing to "you", narrowed the day's count to the category ("10 transfer out
transactions") in every run since. One run invented cents ("$2,176.56" for $2,176.00, because the
prompt showed "2176"), fixed by always sending two decimals.

Claude samples at its default temperature, so rerunning one prompt moves a few summaries either
way. The drop from nine faults to none is the clear change. The differences among the last three
runs (2 to 5 faults) are about that size, so read them as "a few, of one kind", not as a ranking.

## The prompt change broke income classification, and it was caught

The summary rules share a prompt with income classification. The income eval went from 10/10 to
9/10: an interest payment (`INTRST PYMNT`, category `TRANSFER_IN`) came back as "transfer"
instead of "other". This wasn't noise: 10 calls with the old prompt all said "other", and 10 with
the new one all said "transfer". Scoping the new rules to the summary didn't help. The classes
had never been defined, so Claude went by the category label. The prompt now says what each class
is ("transfer is the account holder's own money moved from another account or app", "other is
anything else"), without mentioning interest. Result: 10/10 "other", and the income eval is back
to 10/10.

## The checker, measured

The check is pattern matching, not a second model as judge. A judge would need its own
evaluation, and its mistakes would be harder to see than a regular expression's. Its accuracy
against the hand labels:

| Version | Run | Agrees with hand labels | Real faults caught | False alarms |
| --- | --- | --- | --- | --- |
| v1, written before any summary was read | before | 162/200 | 0 of 9 | 29 |
| v2, tuned on before, after and formatting | dates (held out) | 199/200 | 2 of 2 | 1 |
| v2 | ships (held out) | 196/200 | 5 of 5 | 4 |
| v2 plus two fixes from the held-out runs | every run | 199 or 200 of 200 | 17 of 19 in all | 0 |

v1 missed every real fault: it had no idea of a count being "other" or an ordinal. And it called 29
faithful summaries unfaithful because it didn't know phrasings like "the first travel purchase on
record". v2 added those phrasings and the same-day count checks. It also adds a dollar check: a
"$" number must be the amount. On the held-out runs, all five of its false alarms were one
phrasing, "On 2026-10-04, you made 7 transactions" (the date before the count), plus a "your 9th
transaction" it caught for the wrong reason. Both are fixed now, so those runs no longer count as
held out.

It still can't catch two faults seen in the first runs: a merchant named in place of the category
("through Venmo"), and a comparison stated against the wrong history ("larger than your previous
income deposits" when it was compared with all incoming transactions).

## A bug in my own cases

The first run (not committed) used cases the engine can't produce: an amount compared with the
category's own average in a first-of-its-category transaction, and money coming in on a
`TRANSFER_OUT`. Claude's sentences on those were judged against impossible inputs. The generator
now builds only what the engine can, and a test checks both.

## Cost

Six runs of 200 calls (one discarded, above) at about 11 cents each, plus about 80 single calls to
pin down the income change: about 70 cents in all.

## Why this matters

Recent work finds LLM explanations of credit decisions often don't match what drove them
([AlMarri et al., 2025](https://arxiv.org/abs/2510.25701)). It suggests LLMs work better as a
narrative layer over attributions that can be audited
([Geng et al., 2026](https://arxiv.org/abs/2602.18895)). An ICML 2026 position paper argues that
today's explanation methods can't meet financial regulators' requirements
([Guo, Wu and Yiu](https://icml.cc/virtual/2026/poster/67240)). Here the rules are the audit trail
and Claude only writes the sentence, so the sentence can be checked against them, and is.

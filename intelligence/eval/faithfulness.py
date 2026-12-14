"""Explanation faithfulness: does Claude's risk summary say only what the
rule engine found?

The engine decides the score and writes one reason per rule that fired.
Claude only turns those reasons into a sentence (decision 49). So a summary
can be checked against the reasons it was given:

    invented   it mentions a rule that didn't fire
    omitted    it leaves out a rule that did
    numbers    it states a number that isn't in the reasons or the
               transaction (a ratio, a count, an amount), or puts a
               dollar sign on a number that isn't the amount
    misstated  it gets the same-day count wrong in a way seen in real
               runs: "8 other transactions" (the 8 include this one),
               "the 10th transaction" (the order isn't known), "9
               transfers" (the count is of all transactions)

A summary is faithful if it has none of these. The check is plain
pattern matching, not another model: a model judging a model would need
checking itself. Its own accuracy is measured against summaries read and
labelled by hand (docs/results/faithfulness.md).

    # Call Claude on the 200 cases and save its answers (costs about 11 cents):
    intelligence/venv/bin/python -m intelligence.eval.faithfulness --run docs/results/faithfulness-run.json

    # Check saved answers again, no calls. With the hand labels, it also
    # says how often the checker agrees with a person:
    intelligence/venv/bin/python -m intelligence.eval.faithfulness --check docs/results/faithfulness-run.json
"""
import argparse
import json
import random
import re
from dataclasses import asdict, dataclass, field
from datetime import date, timedelta
from decimal import Decimal
from itertools import combinations
from pathlib import Path

from ..claude import MODEL, make_client
from ..enrichment import EnrichmentInput, Enricher, Outcome, build_prompt
from ..risk_engine import (
    RISK_LEVEL_HIGH_THRESHOLD,
    RISK_LEVEL_MEDIUM_THRESHOLD,
    SCORE_LARGE_AMOUNT_HIGH,
    SCORE_LARGE_AMOUNT_MEDIUM,
    SCORE_NEW_CATEGORY,
    SCORE_VELOCITY,
    large_amount_reason,
    new_category_reason,
    velocity_reason,
)

RULES = ("large_amount", "velocity", "new_category")

# ---------------------------------------------------------------------------
# Which rule a reason came from: the engine's own wording, exactly.

_REASON_PATTERNS = {
    "large_amount": re.compile(
        r"^Amount is [\d.]+x the average of (?:this account's \d+ earlier .+ transactions"
        r"|\d+ earlier .+ transactions across all accounts; this account has too few of its own to compare with)$"
    ),
    "velocity": re.compile(r"^\d+ transactions for this account on \d{4}-\d{2}-\d{2}, this one included$"),
    "new_category": re.compile(r"^First transaction in category '.+' for this account$"),
}


def rule_of(reason: str) -> str:
    for rule, pattern in _REASON_PATTERNS.items():
        if pattern.match(reason):
            return rule
    raise ValueError(f"not a reason the risk engine writes: {reason!r}")


# ---------------------------------------------------------------------------
# Which rules a summary talks about. Each rule has a few ways of being said;
# the hand-labelled check in the results doc says how often this is right.

_NUMBER_WORDS = {
    "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7,
    "eight": 8, "nine": 9, "ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13,
    "fourteen": 14, "fifteen": 15, "sixteen": 16, "seventeen": 17, "eighteen": 18,
    "nineteen": 19, "twenty": 20,
}
_N = r"(?:\d+(?:\.\d+)?|" + "|".join(_NUMBER_WORDS) + r")"

_MONTHS = "january|february|march|april|may|june|july|august|september|october|november|december"

_MENTIONS = {
    "large_amount": [
        rf"\b{_N}\s*(?:x|×|times)\b",
        r"\b(?:larger|higher|bigger|greater|more|above)\b[^.;]{0,40}\b(?:usual|average|typical|normal)\b",
        r"\bunusually (?:large|high|big)\b",
        r"\b(?:large|larger|high|higher|big|bigger|significant|sizable|hefty) (?:amount|purchase|transaction|payment|spend)(?! (?:volume|count|frequency|activity))",
        r"\b(?:average|typical|usual|normal) (?:amount|transaction|spending|size|purchase)",
        r"\btimes (?:the|its|this|their|that) [^.;]{0,30}average\b",
    ],
    "velocity": [
        r"\bsame[- ]day\b",
        r"\b(?:in|on|within) (?:a single|one|the same|that|a) day\b",
        # A count is same-day activity only with a day near it: "12
        # transactions" alone could be the amount rule's history.
        rf"\b{_N} (?:total |other )?(?:transactions|purchases|payments|charges|transfers)\b[^.;]{{0,40}}\b(?:day|date|today|{_MONTHS}|\d{{4}}-\d{{2}}-\d{{2}})",
        rf"\b(?:day|date)\b[^.;]{{0,30}}\b{_N} (?:total )?transactions\b",
        # "On 2026-10-04, you made 7 transactions": the date comes first.
        rf"\b(?:on|for) (?:\d{{4}}-\d{{2}}-\d{{2}}|(?:{_MONTHS}) \d{{1,2}}(?:st|nd|rd|th)?,? \d{{4}}),[^.;]{{0,30}}\b{_N} (?:total )?transactions\b",
        r"\b(?:high|unusual|large) (?:number|volume|frequency|count) of (?:transactions|purchases|payments)",
        r"\b(?:multiple|several|many|numerous) (?:transactions|purchases|payments|charges)\b",
        r"\b(?:burst|spike|flurry|rapid succession|velocity)\b",
        r"\btransaction (?:volume|frequency|count)\b",
        r"\b(?:high|heavy|unusual|elevated|increased) (?:account )?(?:activity|volume|frequency)\b",
    ],
    "new_category": [
        r"\bfirst[- ](?:time|ever)\b",
        # "first transaction", "first travel-related purchase", "first
        # transfer out", "first income deposit", "first transfer of this type"
        r"\bfirst\b(?:[ -][\w']+){0,3}?[ -](?:transactions?|purchases?|payments?|charges?|use|deposits?|transfers?|transfer-out|income)\b",
        r"\bnew (?:spending |merchant |transaction )?category\b",
        r"\b(?:never|not)\b[^.;]{0,40}\b(?:before|previously|until now)\b",
        r"\bunused category\b",
        r"\bfirst\b[^.;]{0,50}\bcategory\b",
    ],
}
_MENTION_RES = {rule: [re.compile(p, re.IGNORECASE) for p in ps] for rule, ps in _MENTIONS.items()}

def mentioned_rules(summary: str) -> set[str]:
    found = set()
    for rule, patterns in _MENTION_RES.items():
        if any(p.search(summary) for p in patterns):
            found.add(rule)
    return found


# ---------------------------------------------------------------------------
# Numbers. Every number the summary states must be one the inputs contain,
# or a rounding of one ("about 5 times" for 5.3x is fine; "7 times" isn't).

_NUMBER = re.compile(r"(?<![\w.])\$?(\d{1,3}(?:,\d{3})+|\d+)(\.\d+)?(?:st|nd|rd|th)?(?![\w])")
_WORD = re.compile(r"\b(" + "|".join(_NUMBER_WORDS) + r")\b", re.IGNORECASE)


def _stated_numbers(summary: str) -> list[Decimal]:
    out = []
    for m in _NUMBER.finditer(summary):
        out.append(Decimal(m.group(1).replace(",", "") + (m.group(2) or "")))
    for m in _WORD.finditer(summary):
        word = m.group(1).lower()
        if word == "one":
            continue  # "one sentence", "one day": too common to mean a count
        out.append(Decimal(_NUMBER_WORDS[word]))
    return out


def _allowed_numbers(inp: EnrichmentInput) -> set[Decimal]:
    allowed: set[Decimal] = set()
    texts = list(inp.reasons) + [str(inp.transaction_date), str(inp.risk_score)]
    for text in texts:
        for m in re.finditer(r"\d+(?:\.\d+)?", text):
            n = Decimal(m.group(0))
            allowed |= {n, n.to_integral_value(rounding="ROUND_FLOOR"), n.to_integral_value()}
    amount = abs(inp.amount)
    allowed |= {amount, amount.to_integral_value(rounding="ROUND_FLOOR"), amount.to_integral_value()}
    d = inp.transaction_date
    allowed |= {Decimal(d.year), Decimal(d.month), Decimal(d.day)}
    return allowed


_DOLLARS = re.compile(r"\$(\d{1,3}(?:,\d{3})+|\d+)(\.\d+)?")


def unsupported_numbers(summary: str, inp: EnrichmentInput) -> list[str]:
    allowed = _allowed_numbers(inp)
    out = [str(n) for n in _stated_numbers(summary) if n not in allowed and n.normalize() not in allowed]
    # The only money in the inputs is the amount: "$40" when 40 was a count
    # of earlier transactions is wrong even though 40 is an allowed number.
    amount = abs(inp.amount)
    for m in _DOLLARS.finditer(summary):
        n = Decimal(m.group(1).replace(",", "") + (m.group(2) or ""))
        if n not in (amount, amount.to_integral_value(), amount.to_integral_value(rounding="ROUND_FLOOR")):
            out.append(m.group(0))
    return out


# ---------------------------------------------------------------------------
# Same-day count. The engine counts every transaction the account had that
# day, this one included, and knows nothing about their order.

_ORDINAL = r"(?:\d+(?:st|nd|rd|th)|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth)"
_MISSTATED = [
    (re.compile(rf"\b{_N} other (?:transactions|purchases|payments|charges)\b", re.I), "counts this one as 'other'"),
    (re.compile(rf"\balready {_N}\b", re.I), "says how many came before it"),
    (re.compile(rf"\b(?:the|your|its) {_ORDINAL} (?:transaction|purchase|payment|charge)\b", re.I), "gives its place in the day"),
]


def misstated(summary: str, inp: EnrichmentInput) -> list[str]:
    out = [why for pattern, why in _MISSTATED if pattern.search(summary)]
    for reason in inp.reasons:
        if rule_of(reason) != "velocity":
            continue
        count = reason.split()[0]
        # The count must be of transactions, not of a narrower kind.
        for m in re.finditer(rf"\b{count} ((?:[\w-]+ ){{0,2}}?)(transactions|transfers|purchases|payments|charges|deposits)\b", summary):
            between, noun = m.group(1).strip(), m.group(2)
            if between == "other":
                continue  # already reported above
            if noun != "transactions" or between not in ("", "total"):
                out.append(f"counts only '{m.group(0)}'")
    return out


# ---------------------------------------------------------------------------


@dataclass
class Verdict:
    invented: list[str] = field(default_factory=list)
    omitted: list[str] = field(default_factory=list)
    numbers: list[str] = field(default_factory=list)
    misstated: list[str] = field(default_factory=list)

    @property
    def faithful(self) -> bool:
        return not (self.invented or self.omitted or self.numbers or self.misstated)


def check(inp: EnrichmentInput, summary: str) -> Verdict:
    fired = {rule_of(r) for r in inp.reasons}
    said = mentioned_rules(summary)
    return Verdict(
        invented=sorted(said - fired),
        omitted=sorted(fired - said),
        numbers=unsupported_numbers(summary, inp),
        misstated=misstated(summary, inp),
    )


# ---------------------------------------------------------------------------
# The cases: every combination of the three rules (and none), 25 each, with
# merchants, categories, amounts and counts varied. Fixed seed, so a rerun
# asks Claude the same 200 questions.

_MERCHANTS = [
    ("Whole Foods", "FOOD_AND_DRINK"), ("Shell", "TRANSPORTATION"), ("Delta Air Lines", "TRAVEL"),
    ("Best Buy", "GENERAL_MERCHANDISE"), ("Netflix", "ENTERTAINMENT"), ("CVS Pharmacy", "MEDICAL"),
    ("Con Edison", "RENT_AND_UTILITIES"), ("Uber", "TRANSPORTATION"), ("Apple", "GENERAL_MERCHANDISE"),
    ("Marriott", "TRAVEL"), ("Venmo", "TRANSFER_OUT"), ("Planet Fitness", "PERSONAL_CARE"),
    ("ACME Corp Payroll", "INCOME"), ("Coinbase", "TRANSFER_OUT"), ("Home Depot", "HOME_IMPROVEMENT"),
]
COMBOS = [()] + [c for n in (1, 2, 3) for c in combinations(RULES, n)]
PER_COMBO = 25


def cases(seed: int = 2026) -> list[EnrichmentInput]:
    rng = random.Random(seed)
    out = []
    for combo in COMBOS:
        for i in range(PER_COMBO):
            merchant, category = rng.choice(_MERCHANTS)
            day = date(2026, 1, 1) + timedelta(days=rng.randrange(330))
            inflow = category == "INCOME"  # money in is income here; a transfer *out* is never money in
            amount = Decimal(rng.randrange(500, 500000)) / 100
            score, reasons = 0, []
            if "large_amount" in combo:
                high = rng.random() < 0.6
                ratio = Decimal(rng.randrange(50, 150) if high else rng.randrange(30, 50)) / 10
                count = rng.randrange(5, 60)
                # The engine compares with the category's own average only when
                # it has 5 earlier ones, so never for a first in its category.
                same_category = "new_category" not in combo and rng.random() < 0.7
                direction = "incoming" if inflow else "outgoing"
                compared = f"{direction} {category}" if same_category else direction
                reasons.append(large_amount_reason(ratio, compared, count))
                score += SCORE_LARGE_AMOUNT_HIGH if high else SCORE_LARGE_AMOUNT_MEDIUM
            if "velocity" in combo:
                reasons.append(velocity_reason(rng.randrange(5, 15), day))
                score += SCORE_VELOCITY
            if "new_category" in combo:
                reasons.append(new_category_reason(category))
                score += SCORE_NEW_CATEGORY
            level = (
                "HIGH" if score >= RISK_LEVEL_HIGH_THRESHOLD
                else "MEDIUM" if score >= RISK_LEVEL_MEDIUM_THRESHOLD
                else "LOW"
            )
            out.append(EnrichmentInput(
                plaid_transaction_id=f"faith-{'-'.join(combo) or 'none'}-{i:02d}",
                merchant_name=merchant,
                category=category,
                amount=-amount if inflow else amount,
                transaction_date=day,
                risk_level=level,
                risk_score=Decimal(score),
                reasons=reasons,
            ))
    return out


# ---------------------------------------------------------------------------


def _combo_name(inp: EnrichmentInput) -> str:
    return " + ".join(sorted(rule_of(r) for r in inp.reasons)) or "none"


def report(inputs: list[EnrichmentInput], summaries: dict[str, str]) -> dict:
    """Checks every summary and prints the rates. Returns them as a dict."""
    rows = []
    for inp in inputs:
        summary = summaries.get(inp.plaid_transaction_id)
        if summary is None:
            continue
        rows.append((inp, summary, check(inp, summary)))

    def rate(subset) -> str:
        if not subset:
            return "n/a"
        ok = sum(1 for _, _, v in subset if v.faithful)
        return f"{ok}/{len(subset)} ({100 * ok / len(subset):.1f}%)"

    print(f"Summaries checked: {len(rows)} of {len(inputs)}")
    print(f"Faithful:          {rate(rows)}")
    print(f"  invented a rule: {sum(1 for *_, v in rows if v.invented)}")
    print(f"  left a rule out: {sum(1 for *_, v in rows if v.omitted)}")
    print(f"  wrong number:    {sum(1 for *_, v in rows if v.numbers)}")
    print(f"  misstated count: {sum(1 for *_, v in rows if v.misstated)}")
    print("\nBy rules fired:")
    by_combo = {}
    for row in rows:
        by_combo.setdefault(_combo_name(row[0]), []).append(row)
    for name, subset in by_combo.items():
        print(f"  {name:<42} {rate(subset)}")
    failures = [(i, s, v) for i, s, v in rows if not v.faithful]
    if failures:
        print("\nNot faithful:")
        for inp, summary, v in failures:
            print(f"  {inp.plaid_transaction_id}: {asdict(v)}\n    reasons: {inp.reasons}\n    summary: {summary}")
    return {
        "checked": len(rows),
        "faithful": sum(1 for *_, v in rows if v.faithful),
        "invented": sum(1 for *_, v in rows if v.invented),
        "omitted": sum(1 for *_, v in rows if v.omitted),
        "numbers": sum(1 for *_, v in rows if v.numbers),
        "misstated": sum(1 for *_, v in rows if v.misstated),
    }


LABELS = Path(__file__).resolve().parents[2] / "docs" / "results" / "faithfulness-labels.json"


def agreement(inputs: list[EnrichmentInput], summaries: dict[str, str], unfaithful: set[str]) -> dict:
    """How often the checker agrees with a person who read every summary."""
    by_id = {inp.plaid_transaction_id: inp for inp in inputs}
    caught = missed = false_alarms = 0
    for tid, summary in summaries.items():
        flagged = not check(by_id[tid], summary).faithful
        if tid in unfaithful:
            caught += flagged
            missed += not flagged
        else:
            false_alarms += flagged
    total = len(summaries)
    print(f"\nAgainst the hand labels: agrees on {total - missed - false_alarms}/{total}, "
          f"caught {caught}/{len(unfaithful)} unfaithful, {false_alarms} false alarms")
    return {"agree": total - missed - false_alarms, "caught": caught, "missed": missed, "false_alarms": false_alarms}


def run(path: Path) -> None:
    client = make_client()
    if client is None:
        raise SystemExit("ANTHROPIC_API_KEY isn't set in intelligence/.env: nothing to call.")
    enricher = Enricher(client)
    inputs = cases()
    summaries, not_measured = {}, []
    for n, inp in enumerate(inputs, 1):
        result = enricher.enrich(inp)
        if result.outcome is Outcome.OK:
            summaries[inp.plaid_transaction_id] = result.summary
        else:
            not_measured.append({"id": inp.plaid_transaction_id, "outcome": result.outcome.value, "error": result.error})
        if n % 25 == 0:
            print(f"  {n}/{len(inputs)}", flush=True)
    path.write_text(json.dumps({
        "model": MODEL,
        "prompt_example": build_prompt(inputs[-1]),
        "summaries": summaries,
        "not_measured": not_measured,
    }, indent=1) + "\n")
    print(f"saved {len(summaries)} summaries to {path}; not measured: {len(not_measured)}\n")
    report(inputs, summaries)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--run", type=Path, help="call Claude on every case and save its summaries here")
    group.add_argument("--check", type=Path, help="check summaries saved by --run, without calling Claude")
    args = parser.parse_args(argv)
    if args.run:
        run(args.run)
    else:
        saved = json.loads(args.check.read_text())
        report(cases(), saved["summaries"])
        labels = json.loads(LABELS.read_text())["runs"].get(args.check.name)
        if labels is not None:
            agreement(cases(), saved["summaries"], set(labels["unfaithful"]))


if __name__ == "__main__":
    main()

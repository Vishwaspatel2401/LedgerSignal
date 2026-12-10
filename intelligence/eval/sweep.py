"""Threshold sweep: would other numbers than 3x, 5x, 5 a day and a score of
20 catch more fraud on IEEE-CIS?

    python -E -s -m intelligence.eval.sweep ~/Downloads/ieee-fraud-detection.zip

Honest by construction:
  - Time split. Thresholds are chosen on the first TUNE_DAYS days and judged
    on the days after, which the choice never saw. Picking and grading on
    the same rows would flatter whatever won.
  - Same logic as the cross-checked rules. Features come from
    reference_rules.features_all, the code that agrees with the real engine
    on all 590,540 transactions, so the sweep can't drift from the engine.

Fast by construction: each transaction's features are computed once, then
bucketed into a few hundred cells (which threshold band its ratio falls in,
its same-day count, new category or not). Every setting is scored by adding
up cells, not by revisiting 590k rows. Ratio bands are found with exact
Fraction comparisons, so a ratio of exactly 3 still counts as 3.
"""
import argparse
import itertools
import sys
from bisect import bisect_right
from collections import Counter
from datetime import timedelta
from fractions import Fraction

from intelligence import risk_engine as rules

from . import ieee_cis, reference_rules
from .metrics import Confusion

TUNE_DAYS = 120  # about 4 of the ~6 months; the last ~2 are the test

AMOUNT_MEDIUM = [Fraction(x) for x in ("1.5", "2", "2.5", "3", "4", "5")]
AMOUNT_HIGH = [Fraction(x) for x in ("3", "4", "5", "7", "10")]
VELOCITY = [2, 3, 4, 5, 6, 8, 10]
LEVEL_MEDIUM = [15, 20, 25, 35, 40]
VELOCITY_CAP = max(VELOCITY)  # counts above this all behave the same

RATIOS = sorted(set(AMOUNT_MEDIUM) | set(AMOUNT_HIGH))


def cell_of(f: reference_rules.Features) -> tuple[int, int, int, bool]:
    """band: -1 when the amount rule can't run, else how many of RATIOS the
    ratio reaches. ratio >= RATIOS[k] exactly when band > k. population_band
    is the same for the all-accounts fallback (decision 67)."""
    band = -1 if f.ratio is None else bisect_right(RATIOS, f.ratio)
    population_band = -1 if f.population_ratio is None else bisect_right(RATIOS, f.population_ratio)
    return band, population_band, min(f.same_day, VELOCITY_CAP), f.new_category


def score_cell(cell, th: reference_rules.Thresholds) -> float:
    band, population_band, same_day, new_category = cell
    score = 0.0
    if band > RATIOS.index(th.amount_high):
        score += rules.SCORE_LARGE_AMOUNT_HIGH
    elif band > RATIOS.index(th.amount_medium):
        score += rules.SCORE_LARGE_AMOUNT_MEDIUM
    elif population_band > RATIOS.index(th.amount_medium):
        score += rules.SCORE_LARGE_AMOUNT_MEDIUM
    if same_day >= th.velocity:
        score += rules.SCORE_VELOCITY
    if new_category:
        score += rules.SCORE_NEW_CATEGORY
    return score


def evaluate(cells: Counter, th: reference_rules.Thresholds) -> Confusion:
    """cells: (cell, is_fraud) -> count. Flagged means MEDIUM or HIGH."""
    flagged = tp = total = fraud = 0
    for (cell, is_fraud), n in cells.items():
        hit = score_cell(cell, th) >= th.level_medium
        total += n
        fraud += n * is_fraud
        flagged += n * hit
        tp += n * (hit and is_fraud)
    return Confusion(flagged, tp, total, fraud)


def f1(c: Confusion) -> float:
    p, r = c.precision, c.recall
    return 2 * p * r / (p + r) if p + r else 0.0


def grid():
    for am, ah, v, lm in itertools.product(AMOUNT_MEDIUM, AMOUNT_HIGH, VELOCITY, LEVEL_MEDIUM):
        if ah > am:
            yield reference_rules.Thresholds(am, ah, v, lm)


def load(zip_path: str, limit: int | None):
    """Cells for the tune and test periods."""
    txns, labels = [], {}
    for t, is_fraud in ieee_cis.read(zip_path, limit):
        txns.append(t)
        labels[t.plaid_transaction_id] = (is_fraud, t.day)
    # History runs across the split: a test-period transaction is compared
    # with everything before it, as it would be in production.
    features = reference_rules.features_all(txns)
    cut = ieee_cis.START_DATE + timedelta(days=TUNE_DAYS)
    tune, test = Counter(), Counter()
    for txn_id, f in features.items():
        is_fraud, day = labels[txn_id]
        (tune if day < cut else test)[(cell_of(f), is_fraud)] += 1
    return tune, test


def describe(th: reference_rules.Thresholds) -> str:
    return (f"amount {float(th.amount_medium):g}x / {float(th.amount_high):g}x, "
            f"velocity {th.velocity} a day, flag at score {th.level_medium:g}")


def row(label: str, c: Confusion) -> str:
    return (f"| {label} | {c.flag_rate:.1%} | {c.precision:.1%} | {c.recall:.1%} "
            f"| {c.lift:.2f}x | {f1(c):.3f} |")


HEADER = "| Setting | Flagged | Precision | Recall | Lift | F1 |\n|---|---|---|---|---|---|"


def one_at_a_time(cells: Counter) -> list[str]:
    """Move one number, keep the rest at today's values."""
    d = reference_rules.DEFAULT
    out = []
    for name, field, values in (
        ("Amount, medium ratio", "amount_medium", [v for v in AMOUNT_MEDIUM if v < d.amount_high]),
        ("Amount, high ratio", "amount_high", [v for v in AMOUNT_HIGH if v > d.amount_medium]),
        ("Velocity, per day", "velocity", VELOCITY),
        ("Score to flag", "level_medium", LEVEL_MEDIUM),
    ):
        out += [f"\n**{name}** (tune period)\n", HEADER]
        for v in values:
            th = reference_rules.Thresholds(**{**d.__dict__, field: v})
            mark = " (today)" if th == d else ""
            out.append(row(f"{float(v):g}{mark}", evaluate(cells, th)))
    return out


def report(tune: Counter, test: Counter) -> str:
    d = reference_rules.DEFAULT
    results = [(th, evaluate(tune, th)) for th in grid()]
    best, _ = max(results, key=lambda r: f1(r[1]))
    tune_d = evaluate(tune, d)
    # Same number of flags as today or fewer, as precise as possible: what an
    # analyst team with a fixed review budget would pick.
    budget, _ = max((r for r in results if r[1].flag_rate <= tune_d.flag_rate),
                    key=lambda r: r[1].precision)
    lines = [
        "# IEEE-CIS: threshold sweep",
        "",
        f"Generated by `python -E -s -m intelligence.eval.sweep`. {len(results)} settings tried.",
        f"Chosen on the first {TUNE_DAYS} days ({sum(tune.values()):,} transactions), "
        f"judged on the rest ({sum(test.values()):,}). Flagged means MEDIUM or HIGH.",
        "",
        "## Test period (never seen while choosing)",
        "",
        HEADER,
        row(f"Today: {describe(d)}", evaluate(test, d)),
        row(f"Best F1 on tune: {describe(best)}", evaluate(test, best)),
        row(f"Most precise, no more flags than today: {describe(budget)}", evaluate(test, budget)),
        "",
        "## Tune period",
        "",
        HEADER,
        row("Today", tune_d),
        row("Best F1", evaluate(tune, best)),
        row("Most precise within today's flag budget", evaluate(tune, budget)),
        "",
        "## One number at a time",
        *one_at_a_time(tune),
        "",
    ]
    return "\n".join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("zip_path")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--out", help="write the markdown here instead of stdout")
    a = ap.parse_args(argv)
    text = report(*load(a.zip_path, a.limit))
    if a.out:
        with open(a.out, "w") as fh:
            fh.write(text)
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""The three risk rules again, in plain Python over a list in memory.

Two jobs:
  - A cross-check. The real engine (risk_engine.py) answers with SQL, one
    transaction at a time, through Kafka. This file reaches the same answers
    a completely different way. If both agree on every one of 590,540
    transactions, a bug would have to be in both, written two different ways.
  - Quick what-ifs. It scores the whole IEEE-CIS set in seconds, so the
    report can show how the result changes with the account definition
    without reloading the database each time.

Thresholds and points are imported from risk_engine, so this checks the
logic, not a copy of the numbers. Same rules as there: amounts and new
categories compare against earlier days only; velocity counts the whole day.
Amounts compare with earlier transactions in the same category and direction
when there are at least MIN_AMOUNT_HISTORY of them, else with all earlier
transactions in the same direction, else not at all. Money in and money out
never mix, and a zero amount is skipped.
"""
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from typing import Callable, Iterable

from intelligence import risk_engine as rules

from .dataset import EvalTransaction

AMOUNT_HIGH = "amount_high"
AMOUNT_MEDIUM = "amount_medium"
VELOCITY = "velocity"
NEW_CATEGORY = "new_category"


@dataclass(frozen=True)
class Score:
    score: float
    level: str
    rules: frozenset[str]
    # How many earlier transactions the amount rule compared with; 0 when it
    # had too few (fewer than MIN_AMOUNT_HISTORY) and couldn't run at all.
    amount_history: int = 0


def level_for(score: float) -> str:
    if score >= rules.RISK_LEVEL_HIGH_THRESHOLD:
        return "HIGH"
    if score >= rules.RISK_LEVEL_MEDIUM_THRESHOLD:
        return "MEDIUM"
    return "LOW"


def score_all(
    txns: Iterable[EvalTransaction],
    account_of: Callable[[EvalTransaction], str] = lambda t: t.account_id,
) -> dict[str, Score]:
    """Score every transaction. account_of lets the report try other
    definitions of "an account" on the same data."""
    by_account: dict[str, list[EvalTransaction]] = defaultdict(list)
    for t in txns:
        by_account[account_of(t)].append(t)

    out: dict[str, Score] = {}
    for history in by_account.values():
        history.sort(key=lambda t: t.day)
        per_day: dict = defaultdict(int)
        for t in history:
            per_day[t.day] += 1

        # Running (total, count) of earlier amounts, keyed by direction
        # (+1 money out, -1 money in) and by (direction, category).
        baseline: dict = defaultdict(lambda: (Decimal(0), 0))
        seen = set()
        i = 0
        while i < len(history):
            day = history[i].day
            j = i
            while j < len(history) and history[j].day == day:
                j += 1
            today = history[i:j]
            for t in today:
                out[t.plaid_transaction_id] = _score_one(t, _baseline_for(t, baseline), seen, per_day[day])
            # Only now does today become "earlier" history.
            for t in today:
                d = _direction(t)
                if d:
                    for key in (d, (d, t.category)):
                        total, count = baseline[key]
                        baseline[key] = (total + abs(t.amount), count + 1)
                seen.add(t.category)
            i = j
    return out


def _direction(t) -> int:
    """+1 money out, -1 money in (Plaid's sign convention), 0 for zero."""
    return (t.amount > 0) - (t.amount < 0)


def _baseline_for(t, baseline) -> tuple[Decimal, int]:
    """(total, count) to compare t with: its category if that has enough
    history, else its direction, else nothing (count 0)."""
    d = _direction(t)
    if not d:
        return Decimal(0), 0
    if t.category:
        total, count = baseline.get((d, t.category), (Decimal(0), 0))
        if count >= rules.MIN_AMOUNT_HISTORY:
            return total, count
    total, count = baseline.get(d, (Decimal(0), 0))
    return (total, count) if count >= rules.MIN_AMOUNT_HISTORY else (Decimal(0), 0)


def _score_one(t, total_count, seen, same_day) -> Score:
    total, count = total_count
    score, fired = 0.0, set()
    if count and total:
        # Exact rational maths, so a ratio of exactly 3 is 3 (decision 55).
        ratio = Fraction(abs(t.amount)) / (Fraction(total) / count)
        if ratio >= Fraction(rules.LARGE_AMOUNT_HIGH_RATIO):
            score += rules.SCORE_LARGE_AMOUNT_HIGH
            fired.add(AMOUNT_HIGH)
        elif ratio >= Fraction(rules.LARGE_AMOUNT_MEDIUM_RATIO):
            score += rules.SCORE_LARGE_AMOUNT_MEDIUM
            fired.add(AMOUNT_MEDIUM)
    if same_day >= rules.VELOCITY_THRESHOLD:
        score += rules.SCORE_VELOCITY
        fired.add(VELOCITY)
    if t.category and t.category not in seen:
        score += rules.SCORE_NEW_CATEGORY
        fired.add(NEW_CATEGORY)
    return Score(score, level_for(score), frozenset(fired), count)


def rules_in(score: float, reasons: list[str]) -> frozenset[str]:
    """Which rules fired, read back from the engine's stored reasons. The
    amount reason reads the same for both strengths, so the score's share
    tells them apart."""
    fired = set()
    for reason in reasons:
        if "x this account's average" in reason:
            other = sum(
                rules.SCORE_VELOCITY if "transactions for this account" in r else
                rules.SCORE_NEW_CATEGORY if r.startswith("First transaction in category") else 0
                for r in reasons
            )
            amount_points = score - other
            fired.add(AMOUNT_HIGH if amount_points == rules.SCORE_LARGE_AMOUNT_HIGH else AMOUNT_MEDIUM)
        elif "transactions for this account" in reason:
            fired.add(VELOCITY)
        elif reason.startswith("First transaction in category"):
            fired.add(NEW_CATEGORY)
    return frozenset(fired)

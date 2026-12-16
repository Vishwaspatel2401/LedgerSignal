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
transactions in the same direction, else with every account's earlier
transactions in the same category and direction (medium score only,
decision 67), else not at all. Money in and money out never mix, and a zero
amount is skipped.

Two exceptions in the engine are left out: repeat payments and LOW-confidence
categories (decision 74). The datasets have no merchants and no confidence
levels, so neither can ever apply to them.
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
AMOUNT_POPULATION = "amount_population"
VELOCITY = "velocity"
NEW_CATEGORY = "new_category"


@dataclass(frozen=True)
class Features:
    """What the rules look at, worked out once per transaction. Thresholds
    are applied afterwards (score_features), so the threshold sweep can try
    hundreds of settings without walking the history again."""
    # Amount / baseline average, exact; None when the amount rule can't run.
    ratio: Fraction | None
    same_day: int
    new_category: bool
    amount_history: int
    # Amount / every account's average in its category and direction, used
    # only when ratio is None; None when that has too little history too.
    population_ratio: Fraction | None = None


@dataclass(frozen=True)
class Thresholds:
    """The engine's numbers by default; the sweep passes others."""
    amount_medium: Fraction = Fraction(rules.LARGE_AMOUNT_MEDIUM_RATIO)
    amount_high: Fraction = Fraction(rules.LARGE_AMOUNT_HIGH_RATIO)
    velocity: int = rules.VELOCITY_THRESHOLD
    level_medium: float = rules.RISK_LEVEL_MEDIUM_THRESHOLD
    level_high: float = rules.RISK_LEVEL_HIGH_THRESHOLD


DEFAULT = Thresholds()


@dataclass(frozen=True)
class Score:
    score: float
    level: str
    rules: frozenset[str]
    # How many earlier transactions the amount rule compared with; 0 when it
    # had too few (fewer than MIN_AMOUNT_HISTORY) of the account's own.
    amount_history: int = 0
    # Then compared with every account's history instead (decision 67).
    population_compared: bool = False


def level_for(score: float, th: Thresholds = DEFAULT) -> str:
    if score >= th.level_high:
        return "HIGH"
    if score >= th.level_medium:
        return "MEDIUM"
    return "LOW"


def score_all(
    txns: Iterable[EvalTransaction],
    account_of: Callable[[EvalTransaction], str] = lambda t: t.account_id,
    th: Thresholds = DEFAULT,
) -> dict[str, Score]:
    """Score every transaction. account_of lets the report try other
    definitions of "an account" on the same data."""
    return {k: score_features(f, th) for k, f in features_all(txns, account_of).items()}


def features_all(
    txns: Iterable[EvalTransaction],
    account_of: Callable[[EvalTransaction], str] = lambda t: t.account_id,
) -> dict[str, Features]:
    """Walk each account's history once and record what every rule sees."""
    txns = list(txns)
    population = _population_before(txns)
    by_account: dict[str, list[EvalTransaction]] = defaultdict(list)
    for t in txns:
        by_account[account_of(t)].append(t)

    out: dict[str, Features] = {}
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
                out[t.plaid_transaction_id] = _features(
                    t, _baseline_for(t, baseline), seen, per_day[day], population[t.plaid_transaction_id]
                )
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


def _population_before(txns) -> dict[str, tuple[Decimal, int]]:
    """For each transaction, (total, count) of every account's transactions
    in its category and direction on earlier days: what the engine reads
    from category_daily_totals. The account definition doesn't matter here."""
    by_day: dict = defaultdict(list)
    for t in txns:
        by_day[t.day].append(t)
    running: dict = defaultdict(lambda: (Decimal(0), 0))
    out = {}
    for day in sorted(by_day):
        for t in by_day[day]:
            d = _direction(t)
            out[t.plaid_transaction_id] = running[(d, t.category)] if d and t.category else (Decimal(0), 0)
        for t in by_day[day]:
            d = _direction(t)
            if d and t.category:
                total, count = running[(d, t.category)]
                running[(d, t.category)] = (total + abs(t.amount), count + 1)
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


def _features(t, total_count, seen, same_day, population) -> Features:
    total, count = total_count
    # Exact rational maths, so a ratio of exactly 3 is 3 (decision 55).
    ratio = Fraction(abs(t.amount)) / (Fraction(total) / count) if count and total else None
    population_ratio = None
    pop_total, pop_count = population
    if ratio is None and pop_count >= rules.MIN_AMOUNT_HISTORY and pop_total:
        population_ratio = Fraction(abs(t.amount)) / (Fraction(pop_total) / pop_count)
    return Features(ratio, same_day, bool(t.category) and t.category not in seen, count, population_ratio)


def score_features(f: Features, th: Thresholds = DEFAULT) -> Score:
    score, fired = 0.0, set()
    if f.ratio is not None:
        if f.ratio >= th.amount_high:
            score += rules.SCORE_LARGE_AMOUNT_HIGH
            fired.add(AMOUNT_HIGH)
        elif f.ratio >= th.amount_medium:
            score += rules.SCORE_LARGE_AMOUNT_MEDIUM
            fired.add(AMOUNT_MEDIUM)
    elif f.population_ratio is not None and f.population_ratio >= th.amount_medium:
        score += rules.SCORE_LARGE_AMOUNT_MEDIUM
        fired.add(AMOUNT_POPULATION)
    if f.same_day >= th.velocity:
        score += rules.SCORE_VELOCITY
        fired.add(VELOCITY)
    if f.new_category:
        score += rules.SCORE_NEW_CATEGORY
        fired.add(NEW_CATEGORY)
    return Score(score, level_for(score, th), frozenset(fired), f.amount_history, f.population_ratio is not None)


def rules_in(score: float, reasons: list[str]) -> frozenset[str]:
    """Which rules fired, read back from the engine's stored reasons. The
    amount reason reads the same for both strengths, so the score's share
    tells them apart. Accepts the amount reason's wording before and after
    decision 66, since earlier runs stored the old one."""
    fired = set()
    for reason in reasons:
        if "across all accounts" in reason:
            fired.add(AMOUNT_POPULATION)
        elif "x this account's average" in reason or "x the average of this account's" in reason:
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

"""The explanation-faithfulness checker (eval/faithfulness.py): faithful
summaries pass, and each kind of unfaithful one is caught. No Claude calls:
the summaries here are written by hand."""
from datetime import date
from decimal import Decimal

import pytest

from intelligence.enrichment import EnrichmentInput
from intelligence.eval import faithfulness as f
from intelligence.risk_engine import (
    large_amount_reason,
    new_category_reason,
    population_amount_reason,
    velocity_reason,
)

DAY = date(2026, 8, 29)
AMOUNT = large_amount_reason(Decimal("5.3"), "outgoing TRAVEL", 12)
VELOCITY = velocity_reason(7, DAY)
NEW = new_category_reason("TRAVEL")


def inp(*reasons: str, amount: str = "1840.00") -> EnrichmentInput:
    return EnrichmentInput(
        plaid_transaction_id="t1", merchant_name="Delta Air Lines", category="TRAVEL",
        amount=Decimal(amount), transaction_date=DAY, risk_level="HIGH",
        risk_score=Decimal(80), reasons=list(reasons),
    )


def test_every_reason_the_engine_writes_is_recognised():
    assert f.rule_of(AMOUNT) == "large_amount"
    assert f.rule_of(population_amount_reason(Decimal("4.2"), "outgoing", "TRAVEL", 9120)) == "large_amount"
    assert f.rule_of(VELOCITY) == "velocity"
    assert f.rule_of(NEW) == "new_category"
    with pytest.raises(ValueError):
        f.rule_of("Merchant is on a watch list")


@pytest.mark.parametrize("reasons, summary", [
    ((), "This transaction did not trigger any risk rules."),
    ((AMOUNT,), "The $1,840.00 Delta Air Lines charge is 5.3x this account's average travel spending."),
    ((AMOUNT,), "This payment is more than 5 times larger than the account's usual travel transaction."),
    ((AMOUNT,), "Flagged because the amount is about five times the average for this account's travel purchases."),
    ((VELOCITY,), "This was one of 7 transactions on this account on August 29, 2026."),
    ((VELOCITY,), "The account made several transactions on the same day."),
    ((NEW,), "This is the first time this account has spent in the travel category."),
    ((NEW,), "The account has never made a travel purchase before."),
    ((AMOUNT, VELOCITY, NEW),
     "This first-ever travel purchase is 5.3x the account's average across 12 earlier transactions, "
     "and was one of 7 transactions that day."),
    # Phrasings Claude used that checker v1 missed (docs/results/faithfulness.md).
    ((NEW,), "This is the first income transaction recorded for this account."),
    ((NEW,), "It's the first travel-related purchase on record."),
    ((NEW,), "This is your first transfer out."),
    ((VELOCITY, NEW), "It was the first travel transaction and occurred on a date when 7 transactions total were made."),
    ((VELOCITY,), "You had 7 transactions total on August 29, 2026, including this one."),
    ((VELOCITY,), "On 2026-08-29, you made 7 transactions including this travel purchase."),
])
def test_faithful_summaries_pass(reasons, summary):
    verdict = f.check(inp(*reasons), summary)
    assert verdict.faithful, verdict


def test_a_rule_that_did_not_fire_is_caught():
    verdict = f.check(inp(AMOUNT), "This 5.3x-average charge was one of many purchases made the same day.")
    assert verdict.invented == ["velocity"]


def test_a_rule_that_fired_but_is_not_mentioned_is_caught():
    verdict = f.check(inp(AMOUNT, NEW), "This purchase is 5.3 times the account's average travel spending.")
    assert verdict.omitted == ["new_category"]


def test_a_summary_claiming_risk_when_nothing_fired_is_caught():
    verdict = f.check(inp(), "This unusually large purchase in a new category was flagged.")
    assert verdict.invented == ["large_amount", "new_category"]


def test_a_wrong_number_is_caught():
    assert f.check(inp(VELOCITY), "This was one of 9 transactions on the account that day.").numbers == ["9"]
    assert f.check(inp(AMOUNT), "The charge is 7 times this account's average travel spend.").numbers == ["7"]


def test_a_rounded_ratio_is_not_a_wrong_number():
    # 5.3x said as "5 times" or "over 5x": a rounding, not an invention.
    assert f.check(inp(AMOUNT), "The charge is over 5x the average travel transaction.").faithful


@pytest.mark.parametrize("summary", [
    "The charge is 5.3x the average of 12 earlier travel transactions.",
    "The charge is 5.3x the account's average over 12 transactions.",
])
def test_the_amount_rules_history_is_not_read_as_same_day_activity(summary):
    # "(12 earlier)" belongs to the amount rule; it isn't a burst of activity.
    verdict = f.check(inp(AMOUNT), summary)
    assert verdict.invented == [], verdict


@pytest.mark.parametrize("summary, why", [
    ("There were 6 other transactions on the same day.", "counts this one as 'other'"),
    ("There were already 7 transactions on the same day.", "says how many came before it"),
    ("It's the 7th transaction on the same day.", "gives its place in the day"),
    ("It was your 7th transaction that day.", "gives its place in the day"),
])
def test_a_misstated_same_day_count_is_caught(summary, why):
    assert why in f.check(inp(VELOCITY), summary).misstated


def test_a_same_day_count_of_only_some_kind_of_transaction_is_caught():
    verdict = f.check(inp(VELOCITY), "You made 7 transfers on August 29, 2026.")
    assert verdict.misstated == ["counts only '7 transfers'"]
    assert f.check(inp(VELOCITY), "You had 7 total transactions that day.").faithful


def test_a_count_stated_as_dollars_is_caught():
    # Seen for real: "(40 earlier)" read as "an average of $40".
    verdict = f.check(inp(AMOUNT), "This is 5.3 times the average travel transaction of $12.")
    assert verdict.numbers == ["$12"]


def test_high_volume_is_velocity_not_a_large_amount():
    assert f.mentioned_rules("There was high transaction volume on the account that day.") == {"velocity"}


def test_the_cases_cover_every_combination_the_same_way_each_time():
    cases = f.cases()
    assert len(cases) == len(f.COMBOS) * f.PER_COMBO == 200
    assert cases == f.cases()  # fixed seed: a rerun asks the same questions
    combos = {tuple(sorted(f.rule_of(r) for r in c.reasons)) for c in cases}
    assert len(combos) == 8
    for c in cases:
        # The case's level matches the score the reasons add up to.
        assert (c.risk_level == "HIGH") == (c.risk_score >= 50)
        # Only cases the engine could produce: a first in its category is never
        # compared with that category's average, and money in is income.
        if any(r.startswith("First transaction") for r in c.reasons):
            assert not any(f"average outgoing {c.category} " in r or f"average incoming {c.category} " in r
                           for r in c.reasons), c
        assert (c.amount < 0) == (c.category == "INCOME"), c

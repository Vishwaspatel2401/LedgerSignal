"""Hard cases for the risk rules: fraud that tries to look normal, and normal
spending that looks like fraud (decision 75).

The anomalies planted in the Sandbox data are easy to catch. These aren't. Each
case says what the right answer is, decided before the rules were run on it.
Where the rules get it wrong, `gap` says why. Those are expected failures, and
strict: if a rule change fixes one, its test fails until `gap` is removed, so
this list always matches what the rules really do.

They show how the rules behave. They don't show how often each case happens.
"""
from dataclasses import dataclass
from datetime import timedelta

import pytest

from intelligence.models import Transaction
from intelligence.risk_engine import score_transaction_id
from intelligence.tests.test_removed_transactions import TODAY, add_txn

FRAUD, NORMAL = "fraud", "normal"


@dataclass(frozen=True)
class Pay:
    merchant: str
    amount: str
    category: str
    days_ago: int = 0


@dataclass(frozen=True)
class Case:
    name: str
    kind: str          # FRAUD should be flagged, NORMAL shouldn't
    now: Pay           # the transaction being judged
    before: tuple[Pay, ...] = ()
    gap: str | None = None


def every(days: int, first: int, merchant: str, amount: str, category: str) -> list[Pay]:
    """One payment every `days` days over the last 180, the latest `first` days ago."""
    return [Pay(merchant, amount, category, d) for d in range(first, 181, days)]


# One ordinary account: 180 days of everyday spending, bills and a salary.
ORDINARY = [
    *every(7, 3, "Corner Grocer", "80.00", "FOOD_AND_DRINK"),
    *every(4, 2, "Daily Coffee", "6.00", "FOOD_AND_DRINK"),
    *every(7, 5, "Fuel Stop", "45.00", "TRANSPORTATION"),
    *every(30, 12, "Streamly", "15.00", "ENTERTAINMENT"),
    *every(21, 9, "Home Store", "60.00", "GENERAL_MERCHANDISE"),
    *every(30, 18, "City Electric", "90.00", "RENT_AND_UTILITIES"),
    *every(14, 6, "Acme Payroll", "-2000.00", "INCOME"),
]
RENT = every(30, 30, "Parkview Apts", "1400.00", "RENT_AND_UTILITIES")


def laptop(days_ago=0):
    return Pay("Gadget Shop", "900.00", "GENERAL_MERCHANDISE", days_ago)


def rent(amount="1400.00", days_ago=0):
    return Pay("Parkview Apts", amount, "RENT_AND_UTILITIES", days_ago)


CASES = [
    # --- fraud ---
    Case("large purchase at a new shop", FRAUD, laptop()),
    Case("same charge again 2 days later", FRAUD, laptop(), (laptop(2),)),
    Case("same charge again 30 days later", FRAUD, laptop(), (laptop(30),),
         gap="looks like a monthly bill (the cost of decision 74)"),
    Case("rent charged again 2 days later", FRAUD, rent(), (rent(days_ago=2),),
         gap="1,400 is a normal amount for this category; no rule looks for duplicates"),
    Case("rent jumps from 1,400 to 2,500", FRAUD, rent("2500.00")),
    Case("small test charges, then a large one", FRAUD, laptop(),
         tuple(Pay("Web Pay", "1.00", "GENERAL_MERCHANDISE") for _ in range(3))),
    Case("six small charges in one day", FRAUD, Pay("Web Pay", "20.00", "GENERAL_MERCHANDISE"),
         tuple(Pay("Web Pay", "20.00", "GENERAL_MERCHANDISE") for _ in range(5))),
    Case("one 150 charge a day for five days", FRAUD, Pay("Gift Cards Co", "150.00", "GENERAL_MERCHANDISE"),
         tuple(Pay("Gift Cards Co", "150.00", "GENERAL_MERCHANDISE", d) for d in range(1, 5)),
         gap="each is under 3x the average, and no rule adds up several days"),
    Case("one ordinary-sized charge at a new shop", FRAUD, Pay("Web Pay", "45.00", "GENERAL_MERCHANDISE"),
         gap="nothing about it stands out"),
    Case("first transfer out, 2,000", FRAUD, Pay("Wire Transfer", "2000.00", "TRANSFER_OUT")),
    # --- normal ---
    Case("monthly rent", NORMAL, rent()),
    Case("rent rises by 5%", NORMAL, rent("1470.00")),
    Case("electricity doubles in winter", NORMAL, Pay("City Electric", "190.00", "RENT_AND_UTILITIES")),
    Case("loan payment, third month", NORMAL, Pay("Auto Lender", "650.00", "LOAN_PAYMENTS"),
         tuple(Pay("Auto Lender", "650.00", "LOAN_PAYMENTS", d) for d in (30, 60))),
    Case("yearly insurance, last year's bill known", NORMAL, Pay("Safe Insurance", "1200.00", "GENERAL_SERVICES"),
         (Pay("Safe Insurance", "1150.00", "GENERAL_SERVICES", 365),)),
    Case("yearly insurance, seen for the first time", NORMAL, Pay("Safe Insurance", "1200.00", "GENERAL_SERVICES"),
         gap="no earlier bill to compare it with"),
    Case("weekly childcare, second week", NORMAL, Pay("Little Steps", "600.00", "GENERAL_SERVICES"),
         (Pay("Little Steps", "600.00", "GENERAL_SERVICES", 7),),
         gap="the earlier payment is under 20 days old (decision 74)"),
    Case("groceries for a party", NORMAL, Pay("Corner Grocer", "250.00", "FOOD_AND_DRINK"),
         gap="coffees and groceries share one average, so it looks 7.6x too large"),
    Case("five small purchases on a shopping day", NORMAL, Pay("Home Store", "25.00", "GENERAL_MERCHANDISE"),
         tuple(Pay(f"Shop {i}", "25.00", "GENERAL_MERCHANDISE") for i in range(4)),
         gap="five in a day is the velocity limit, whatever they cost"),
    Case("yearly bonus", NORMAL, Pay("Acme Payroll", "-8000.00", "INCOME"),
         gap="money in is judged like money out"),
]


def score(session, case: Case):
    for i, p in enumerate([case.now, *case.before, *ORDINARY, *RENT]):
        add_txn(session, f"t{i}", p.amount, category=p.category, day=TODAY - timedelta(days=p.days_ago))
        session.query(Transaction).filter_by(plaid_transaction_id=f"t{i}").update({"merchant_name": p.merchant})
    return score_transaction_id(session, "t0")


@pytest.mark.parametrize("case", [
    pytest.param(c, id=c.name, marks=[pytest.mark.xfail(strict=True, raises=AssertionError, reason=c.gap)] if c.gap else [])
    for c in CASES
])
def test_hard_case(db_session, case):
    result = score(db_session, case)
    assert (result.level != "LOW") is (case.kind == FRAUD), (result.level, result.reasons)

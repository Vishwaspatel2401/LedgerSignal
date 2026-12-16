"""The risk engine: three rules that score one stored transaction.

An event only says which transaction to score. Everything the rules use is
read from the `transactions` table, where Go has already normalized the
merchant and category, so that logic isn't repeated here. The row is always
there: Go commits it in the same database transaction as the event.

Point-in-time rule: a transaction is only compared with history from
*before* its own date. Without this, a transaction's score changed as later
transactions arrived (a "first ever" category stopped being first once a
second one showed up), so the same transaction scored differently on day 1
and day 30, and replaying an old event gave a different answer. With it, a
score depends only on what was known on that date, so re-scoring, re-seeding
and replaying all give the same result. The amount is also read from the
stored row, not the event, for the same reason: an old event replayed after
a newer change still scores the current data.
"""
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import and_, func, or_
from sqlalchemy.orm import Session

from .models import CategoryDailyTotal, Transaction, is_live
from .schemas import NormalizedTransactionEvent

# Saved with every score, so a stored score can be traced to the rules that made
# it (decision 73). Add 1 when a change here can change a score, level or
# reason, and say what changed:
#   1  the rules as of decision 67, the first version recorded
#   2  no amount points for a repeat payment, no new-category points when Plaid
#      isn't sure of the category (decision 74)
RULES_VERSION = 2

# Hand-set. A sweep of 840 settings on real fraud labels found nothing better
# (decision 61).
LARGE_AMOUNT_HIGH_RATIO = Decimal("5")  # amount is >= 5x the account's average -> high-weight flag
LARGE_AMOUNT_MEDIUM_RATIO = Decimal("3")  # amount is >= 3x the account's average -> medium-weight flag
VELOCITY_THRESHOLD = 5           # this many same-day transactions -> flag
# The amount rule needs this many earlier transactions to compare with, in
# the same category if it has that many, else in the same direction. Fewer
# than that and "typical for this account" is a guess (decision 60).
MIN_AMOUNT_HISTORY = 5
# A large amount is normal if the account paid the same merchant within 20% of
# it, at least 20 days before: monthly rent, but not a repeat charge two days
# later (decision 74).
REPEAT_AMOUNT_TOLERANCE = Decimal("0.20")
REPEAT_MIN_DAYS = 20

SCORE_LARGE_AMOUNT_HIGH = 40
SCORE_LARGE_AMOUNT_MEDIUM = 20
SCORE_VELOCITY = 25
SCORE_NEW_CATEGORY = 15

RISK_LEVEL_HIGH_THRESHOLD = 50
RISK_LEVEL_MEDIUM_THRESHOLD = 20


@dataclass
class RiskAssessment:
    score: float
    level: str
    reasons: list[str] = field(default_factory=list)
    rule_version: int = RULES_VERSION


# The reason each rule gives, in one place: the explanation-faithfulness
# check (eval/faithfulness.py) builds its test cases with these, so they
# can't drift from what the engine actually says.
# Worded so nobody, Claude included, can misread them: "(40 earlier)" was
# read as a $40 average, and a bare day count as "N others" (decision 66).
def large_amount_reason(ratio, compared_with: str, count: int) -> str:
    return f"Amount is {ratio:.1f}x the average of this account's {count} earlier {compared_with} transactions"


def population_amount_reason(ratio, direction: str, category: str, count: int) -> str:
    return (
        f"Amount is {ratio:.1f}x the average of {count} earlier {direction} {category} transactions"
        " across all accounts; this account has too few of its own to compare with"
    )


def velocity_reason(count: int, day) -> str:
    return f"{count} transactions for this account on {day}, this one included"


def new_category_reason(category: str) -> str:
    return f"First transaction in category '{category}' for this account"


def score_transaction(session: Session, event: NormalizedTransactionEvent) -> RiskAssessment:
    """Score the transaction an event points at. Only the event's ID is used:
    everything else comes from the stored row (see the module docstring)."""
    return score_transaction_id(session, event.plaid_transaction_id)


def score_transaction_id(session: Session, plaid_transaction_id: str) -> RiskAssessment:
    """Runs every rule against one stored transaction and adds up the points.
    Also used by rescore.py to backfill scores after a rule change."""
    txn = (
        session.query(Transaction)
        .filter(Transaction.plaid_transaction_id == plaid_transaction_id)
        .one_or_none()
    )
    if txn is None:
        # Go stores the row before its event exists, so this is a real fault.
        # Scoring nothing as 0 would hide it.
        raise LookupError(
            f"no transactions row found for plaid_transaction_id={plaid_transaction_id}"
        )

    fired = [
        result
        for result in (_amount_rule(session, txn), _velocity_rule(session, txn), _new_category_rule(session, txn))
        if result is not None
    ]
    score = float(sum(points for points, _ in fired))
    return RiskAssessment(score=score, level=level_for(score), reasons=[reason for _, reason in fired])


def level_for(score: float) -> str:
    if score >= RISK_LEVEL_HIGH_THRESHOLD:
        return "HIGH"
    if score >= RISK_LEVEL_MEDIUM_THRESHOLD:
        return "MEDIUM"
    return "LOW"


# Each rule returns (points, reason), or None if it didn't fire.
Fired = tuple[int, str]


def _earlier(txn: Transaction) -> tuple:
    """The account's live transactions from before this one's date (see the
    module docstring). That also leaves out the transaction itself.

    The rules that run on every transaction only touch account_id, transaction_date, amount, category and
    removed_at, which are all in the covering index (migration 000010), so
    Postgres answers them from the index without reading the table. Keep it
    that way: count rows with func.count(), not count(Transaction.id), and
    add any new column a rule needs to the index (decision 57). The exception
    is _is_repeat_payment, which runs only when an amount looks large.
    """
    return (
        Transaction.account_id == txn.account_id,
        Transaction.transaction_date < txn.transaction_date,
        is_live(),
    )


def _amount_rule(session: Session, txn: Transaction) -> Fired | None:
    """An unusually large amount, unless it's a repeat payment like rent."""
    fired = _large_amount(session, txn)
    if fired and _is_repeat_payment(session, txn):
        return None
    return fired


def _is_repeat_payment(session: Session, txn: Transaction) -> bool:
    """Has this account had a similar amount with this merchant, in the same
    direction, at least REPEAT_MIN_DAYS before?

    Merchants match on Plaid's merchant_entity_id. Plaid doesn't always give
    one, so if either side has none, they match on name instead.
    """
    merchant_id = (txn.raw_payload or {}).get("merchant_entity_id")
    earlier_id = Transaction.raw_payload["merchant_entity_id"].astext
    same_merchant = []
    if merchant_id:
        same_merchant.append(earlier_id == merchant_id)
    if txn.merchant_name:
        same_name = func.lower(Transaction.merchant_name) == func.lower(txn.merchant_name)
        same_merchant.append(and_(same_name, earlier_id.is_(None)) if merchant_id else same_name)
    if not same_merchant:
        return False
    # Amounts keep their sign, so money in never matches money out.
    return session.query(
        session.query(Transaction)
        .filter(
            *_earlier(txn),
            Transaction.transaction_date <= txn.transaction_date - timedelta(days=REPEAT_MIN_DAYS),
            func.abs(Transaction.amount - txn.amount) <= REPEAT_AMOUNT_TOLERANCE * func.abs(Transaction.amount),
            or_(*same_merchant),
        )
        .exists()
    ).scalar()


def _large_amount(session: Session, txn: Transaction) -> Fired | None:
    """Is this amount unusually large for this account? $2,000 is normal for
    one account and far out of pattern for another.

    It's compared with, in order:
      1. the account's own earlier transactions (_own_history),
      2. if it has too few, every account's earlier transactions in the same
         category and direction (_population_history). That's weaker evidence,
         so it only ever adds the medium score (decision 67),
      3. if even that has too few, nothing.

    Compared as amount * count >= ratio * total, not amount / average: the
    average is usually a repeating decimal, and Postgres rounds it. An amount
    of exactly 3x (17.00 against 34.00 over 6 transactions) came out as
    2.99999999999999998x and wasn't flagged (decision 55).
    """
    if txn.amount == 0:
        return None  # no direction, so nothing to compare it with
    amount = abs(txn.amount)
    direction = "outgoing" if txn.amount > 0 else "incoming"

    total, count, compared_with = _own_history(session, txn, direction)
    if count >= MIN_AMOUNT_HISTORY:
        reason = large_amount_reason(amount * count / total, compared_with, count)
        if amount * count >= LARGE_AMOUNT_HIGH_RATIO * total:
            return SCORE_LARGE_AMOUNT_HIGH, reason
        if amount * count >= LARGE_AMOUNT_MEDIUM_RATIO * total:
            return SCORE_LARGE_AMOUNT_MEDIUM, reason
        return None

    total, count = _population_history(session, txn)
    if count >= MIN_AMOUNT_HISTORY and amount * count >= LARGE_AMOUNT_MEDIUM_RATIO * total:
        return SCORE_LARGE_AMOUNT_MEDIUM, population_amount_reason(
            amount * count / total, direction, txn.category, count
        )
    return None


def _own_history(session: Session, txn: Transaction, direction: str) -> tuple[Decimal, int, str]:
    """(total, count, what they are) of the account's earlier transactions:
    those in the same category if there are MIN_AMOUNT_HISTORY of them, else
    all in the same direction, so a large first purchase in a new category is
    still compared with something.

    Money in and money out never mix (decision 59; Plaid: positive is money
    out). Nor do categories when there's a choice: a monthly fee and a cash
    withdrawal are both money out, and averaging them made every withdrawal
    look large (decision 60).
    """
    same_direction = Transaction.amount > 0 if txn.amount > 0 else Transaction.amount < 0

    def history(*narrower) -> tuple[Decimal, int]:
        total, count = (
            session.query(func.sum(func.abs(Transaction.amount)), func.count())
            .filter(*_earlier(txn), same_direction, *narrower)
            .one()
        )
        return total or Decimal(0), count

    if txn.category:
        total, count = history(Transaction.category == txn.category)
        if count >= MIN_AMOUNT_HISTORY:
            return total, count, f"{direction} {txn.category}"
    return *history(), direction


def _population_history(session: Session, txn: Transaction) -> tuple[Decimal, int]:
    """(total, count) of every account's earlier transactions in the same
    category and direction. Read from running totals a trigger keeps
    (migration 000013): one row per item per day, not every transaction."""
    if not txn.category:
        return Decimal(0), 0
    total, count = (
        session.query(func.sum(CategoryDailyTotal.total), func.sum(CategoryDailyTotal.count))
        .filter(
            CategoryDailyTotal.category == txn.category,
            CategoryDailyTotal.money_out == (txn.amount > 0),
            CategoryDailyTotal.day < txn.transaction_date,
        )
        .one()
    )
    return total or Decimal(0), int(count or 0)


def _velocity_rule(session: Session, txn: Transaction) -> Fired | None:
    """Many transactions on one day, an early sign of fraud or a stolen login.
    Counts the whole day, this transaction included: Plaid gives a date, not a
    time, so nothing smaller than a day can be put in order."""
    count = (
        session.query(func.count())
        .filter(
            Transaction.account_id == txn.account_id,
            Transaction.transaction_date == txn.transaction_date,
            is_live(),
        )
        .scalar()
    )
    if count < VELOCITY_THRESHOLD:
        return None
    return SCORE_VELOCITY, velocity_reason(count, txn.transaction_date)


def _new_category_rule(session: Session, txn: Transaction) -> Fired | None:
    """A category this account hasn't used before this date. Worth little on
    its own, more alongside another rule. Skipped when Plaid's confidence in
    the category is LOW: the category may be wrong, so "new" means little."""
    if not txn.category:
        return None
    plaid_category = (txn.raw_payload or {}).get("personal_finance_category") or {}
    if plaid_category.get("confidence_level") == "LOW":
        return None
    used_before = (
        session.query(func.count())
        .filter(*_earlier(txn), Transaction.category == txn.category)
        .scalar()
    )
    if used_before:
        return None
    return SCORE_NEW_CATEGORY, new_category_reason(txn.category)

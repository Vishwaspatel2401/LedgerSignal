"""The Risk Signal Engine — rule-based transaction risk scoring (README's
"smaller analog to Plaid's Signal product").

Design note: NormalizedTransactionEvent carries account_id,
plaid_transaction_id, amount, currency, pending status, event_type and the
raw payload — but not merchant_name/category directly. Rather than re-deriving those from
raw_payload (duplicating Go's normalization logic in a second language), this
engine looks the transaction back up in the `transactions` table by
plaid_transaction_id, which is guaranteed to already exist there — Go's
SaveTransaction runs and commits before the event is ever published (see
SyncItemTransactions in internal/api/handlers.go). Postgres, not the event, is
the source of truth for normalized fields; the event is just the trigger.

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
from decimal import Decimal

from sqlalchemy import func
from sqlalchemy.orm import Session

from .models import CategoryDailyTotal, Transaction, is_live
from .schemas import NormalizedTransactionEvent

# Thresholds — deliberately simple, named constants rather than magic numbers
# scattered through the rules below, so tuning them later is a one-line change.
LARGE_AMOUNT_HIGH_RATIO = Decimal("5")  # amount is >= 5x the account's average -> high-weight flag
LARGE_AMOUNT_MEDIUM_RATIO = Decimal("3")  # amount is >= 3x the account's average -> medium-weight flag
VELOCITY_THRESHOLD = 5           # this many same-day transactions -> flag
# The amount rule needs this many earlier transactions to compare with, in
# the same category if it has that many, else in the same direction. Fewer
# than that and "typical for this account" is a guess (decision 60).
MIN_AMOUNT_HISTORY = 5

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
    """Runs every rule against one stored transaction and returns the combined
    result. Also used by rescore.py to backfill scores after a rule change."""
    score = 0.0
    reasons: list[str] = []

    txn = (
        session.query(Transaction)
        .filter(Transaction.plaid_transaction_id == plaid_transaction_id)
        .one_or_none()
    )
    if txn is None:
        # Shouldn't happen in normal operation (Go writes the row before
        # publishing), but fail loudly rather than scoring against nothing —
        # a silent zero-score here would be worse than an obvious error.
        raise LookupError(
            f"no transactions row found for plaid_transaction_id={plaid_transaction_id}"
        )

    # From the stored row, not the event: a stale event (e.g. replayed from
    # the DLQ after a newer "modified") must not score an outdated amount.
    amount = abs(txn.amount)

    # Every history query below only looks at live transactions dated before
    # this one (see the module docstring). That also excludes the
    # transaction itself.
    #
    # They only touch account_id, transaction_date, amount, category and
    # removed_at, which are all in the covering index (migration 000010), so
    # Postgres answers them from the index without reading the table. Keep it
    # that way: count rows with func.count(), not count(Transaction.id), and
    # add any new column a rule needs to the index (decision 57).
    earlier = (
        Transaction.account_id == txn.account_id,
        Transaction.transaction_date < txn.transaction_date,
        is_live(),
    )

    # Rule 1: is this amount unusually large for THIS account specifically,
    # not against some global threshold? A $2,000 transaction is normal for
    # one account and wildly out of pattern for another.
    #
    # "Typical for this account" means, in order:
    #   1. the account's earlier transactions in the same category and the
    #      same direction (a cash withdrawal against earlier cash withdrawals),
    #   2. if that category has fewer than MIN_AMOUNT_HISTORY, all its earlier
    #      transactions in the same direction, so a large first purchase in a
    #      new category is still compared with something,
    #   3. if that's fewer than MIN_AMOUNT_HISTORY too, every account's
    #      earlier transactions in the same category and direction. A new
    #      customer's first large purchase used to be skipped: 79.6% of
    #      IEEE-CIS couldn't be scored. It's weaker evidence than the
    #      account's own history, so it only ever adds the medium score
    #      (decision 67),
    #   4. if even that has fewer than MIN_AMOUNT_HISTORY, no flag.
    # Money in and money out never mix (decision 59; Plaid: positive is money
    # out). Within a direction, different kinds of transaction don't mix
    # either: on real bank data a monthly fee and a cash withdrawal are both
    # money out, and averaging them made every withdrawal look large
    # (decision 60). A zero amount has no direction and is skipped.
    #
    # Compared as amount * count >= ratio * total, not amount / average:
    # the average is usually a repeating decimal, and Postgres rounds it.
    # An amount of exactly 3x (17.00 against 34.00 over 6 transactions)
    # came out as 2.99999999999999998x and wasn't flagged. Multiplying
    # keeps everything exact (decision 55).
    if txn.amount != 0:
        money_out = txn.amount > 0
        same_direction = Transaction.amount > 0 if money_out else Transaction.amount < 0

        def history(*narrower):
            return (
                session.query(func.sum(func.abs(Transaction.amount)), func.count())
                .filter(*earlier, same_direction, *narrower)
                .one()
            )

        direction = "outgoing" if money_out else "incoming"
        total, count = history(Transaction.category == txn.category) if txn.category else (None, 0)
        compared_with = f"{direction} {txn.category}"
        if count < MIN_AMOUNT_HISTORY:
            total, count = history()
            compared_with = direction
        if count >= MIN_AMOUNT_HISTORY and total and total > 0:
            ratio = amount * count / total  # only for the reason text
            reason = large_amount_reason(ratio, compared_with, count)
            if amount * count >= LARGE_AMOUNT_HIGH_RATIO * total:
                score += SCORE_LARGE_AMOUNT_HIGH
                reasons.append(reason)
            elif amount * count >= LARGE_AMOUNT_MEDIUM_RATIO * total:
                score += SCORE_LARGE_AMOUNT_MEDIUM
                reasons.append(reason)
        elif txn.category:
            # Running totals kept by a trigger (migration 000013): one row
            # per item per day, not every earlier transaction.
            total, count = (
                session.query(func.sum(CategoryDailyTotal.total), func.sum(CategoryDailyTotal.count))
                .filter(
                    CategoryDailyTotal.category == txn.category,
                    CategoryDailyTotal.money_out == money_out,
                    CategoryDailyTotal.day < txn.transaction_date,
                )
                .one()
            )
            if count and count >= MIN_AMOUNT_HISTORY and total and total > 0:
                if amount * count >= LARGE_AMOUNT_MEDIUM_RATIO * total:
                    score += SCORE_LARGE_AMOUNT_MEDIUM
                    reasons.append(population_amount_reason(amount * count / total, direction, txn.category, int(count)))

    # Rule 2: transaction velocity — a burst of activity on the same day is a
    # common early signal for both fraud and account takeover. This one counts
    # the whole day, including this transaction: Plaid only gives a date, not
    # a time, so the day is the smallest unit we can order by.
    same_day_count = (
        session.query(func.count())
        .filter(
            Transaction.account_id == txn.account_id,
            Transaction.transaction_date == txn.transaction_date,
            is_live(),
        )
        .scalar()
        or 0
    )
    if same_day_count >= VELOCITY_THRESHOLD:
        score += SCORE_VELOCITY
        reasons.append(velocity_reason(same_day_count, txn.transaction_date))

    # Rule 3: a category this account has never used *before this date* is
    # worth a small flag — not damning on its own, but meaningful combined
    # with the other two.
    if txn.category:
        prior_category_count = (
            session.query(func.count())
            .filter(*earlier, Transaction.category == txn.category)
            .scalar()
            or 0
        )
        if prior_category_count == 0:
            score += SCORE_NEW_CATEGORY
            reasons.append(new_category_reason(txn.category))

    if score >= RISK_LEVEL_HIGH_THRESHOLD:
        level = "HIGH"
    elif score >= RISK_LEVEL_MEDIUM_THRESHOLD:
        level = "MEDIUM"
    else:
        level = "LOW"

    return RiskAssessment(score=score, level=level, reasons=reasons)

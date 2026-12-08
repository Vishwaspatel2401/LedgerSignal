"""The IEEE-CIS Fraud Detection dataset as LedgerSignal transactions.

Source: Vesta Corporation's real e-commerce transactions, released for the
2019 IEEE-CIS Kaggle competition. Only train_transaction.csv has fraud labels
(590,540 rows, 3.5% fraud), so that's the only file used. It is read straight
from the competition zip: nothing is unzipped and the data never enters this
repository.

Three things the dataset doesn't give us, and what we do instead:

1. No account ID. The rules compare each transaction with the same account's
   history, so the account has to be built from other columns. We use
   card1 + addr1 + the day the card was first used, which is the transaction
   day minus D1 ("days since the card's first transaction"). Decision 53 in
   docs/decisions.md has the measurements behind the choice: card1 alone
   lumps thousands of people into one "account".
2. No dates. TransactionDT is seconds since an unknown start. We put day 0 on
   START_DATE (2017-12-01, the start most competitors settled on). Only the
   gaps between days matter to the rules, so the choice doesn't change any
   score.
3. No merchant category. ProductCD (5 values: W, C, R, H, S) stands in for
   it, so the "first time in this category" rule has little to work with.

The fraud label is returned next to each transaction, never inside it. It
isn't written to the evaluation database, so nothing being evaluated can
see it.
"""
import csv
import io
import zipfile
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Iterator

MEMBER = "train_transaction.csv"
START_DATE = date(2017, 12, 1)
SECONDS_PER_DAY = 86400
ITEM_ID = "eval-ieee-cis"
CENTS = Decimal("0.01")


@dataclass(frozen=True)
class EvalTransaction:
    """One dataset row, shaped like a row of the transactions table."""
    plaid_transaction_id: str
    account_id: str
    amount: Decimal
    currency: str
    category: str
    day: date
    raw: dict


def account_id(card1: str, addr1: str, d1: str, day_number: int) -> str:
    """card1 + billing address + the day the card was first used.

    A missing addr1 or D1 becomes "na" rather than dropping the row: those
    transactions still happened, they just group less precisely.
    """
    addr = _whole(addr1) if addr1 else "na"
    card_start = str(day_number - int(float(d1))) if d1 else "na"
    return f"ieee:{card1}:{addr}:{card_start}"


def to_transaction(row: dict[str, str]) -> tuple[EvalTransaction, bool]:
    """Convert one CSV row. Returns the transaction and its fraud label."""
    seconds = int(float(row["TransactionDT"]))
    day_number = seconds // SECONDS_PER_DAY
    txn_id = row["TransactionID"]
    txn = EvalTransaction(
        plaid_transaction_id=f"ieee-{txn_id}",
        account_id=account_id(row["card1"], row["addr1"], row["D1"], day_number),
        # Up to 3 decimal places in the file; the table stores 2.
        amount=Decimal(row["TransactionAmt"]).quantize(CENTS, rounding=ROUND_HALF_UP),
        currency="USD",
        category=row["ProductCD"],
        day=START_DATE + timedelta(days=day_number),
        # Enough to trace a row back to the dataset. Deliberately not the
        # whole row: it would include the label.
        raw={"source": "ieee-cis", "TransactionID": int(txn_id), "TransactionDT": seconds},
    )
    return txn, row["isFraud"] == "1"


def read(zip_path: str, limit: int | None = None) -> Iterator[tuple[EvalTransaction, bool]]:
    """Yield (transaction, is_fraud) in file order, which is time order."""
    with zipfile.ZipFile(zip_path) as archive, archive.open(MEMBER) as member:
        rows = csv.DictReader(io.TextIOWrapper(member, encoding="utf-8", newline=""))
        for i, row in enumerate(rows):
            if limit is not None and i >= limit:
                return
            yield to_transaction(row)


def _whole(value: str) -> str:
    # addr1 is stored as "315.0"; the account ID should say "315".
    return str(int(float(value)))

"""The Berka dataset (PKDD'99 Financial) as LedgerSignal transactions.

Source: real records from a Czech bank, 1993-1998, prepared by Petr Berka
and Marta Sochorova for the PKDD'99 Discovery Challenge. Now hosted by the
CTU Prague Relational Dataset Repository (database "financial"). No licence
is stated, so only code and aggregate results are published here, never the
data. Its trans and account tables are exported to tab-separated files
outside the repository (see `docs/results/berka.md` for how).

What it has that IEEE-CIS doesn't: real account IDs, real dates, and long
histories (a median of 208 transactions per account). What it doesn't have:
any fraud labels. So it measures something different: how often the rules
flag ordinary accounts doing ordinary things.

The Czech codes become categories like the ones Plaid uses. The purpose
code (k_symbol) is used when there is one; otherwise the operation.
Amounts are in whole CZK in this copy of the data.
"""
import csv
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Iterator

from .dataset import EvalTransaction

ITEM_ID = "eval-berka"
TRANS_FILE = "trans.tsv"
CENTS = Decimal("0.01")

MONEY_IN = "PRIJEM"  # credit; VYDAJ (debit) and VYBER (withdrawal) are money out

PURPOSE = {  # k_symbol
    "UROK": "INTEREST_EARNED",
    "SLUZBY": "BANK_FEES",            # payment for the account statement
    "SANKC. UROK": "PENALTY_INTEREST",  # charged when the balance goes negative
    "SIPO": "HOUSEHOLD_BILLS",
    "DUCHOD": "PENSION",
    "POJISTNE": "INSURANCE",
    "UVER": "LOAN_PAYMENT",
}
OPERATION = {
    "VKLAD": "CASH_DEPOSIT",
    "VYBER": "CASH_WITHDRAWAL",
    "VYBER KARTOU": "CARD_WITHDRAWAL",
    "PREVOD Z UCTU": "TRANSFER_IN",
    "PREVOD NA UCET": "TRANSFER_OUT",
}


def category(operation: str, k_symbol: str) -> str:
    return PURPOSE.get(k_symbol.strip()) or OPERATION.get(operation.strip()) or "OTHER"


def to_transaction(row: dict[str, str]) -> EvalTransaction:
    amount = Decimal(row["amount"]).quantize(CENTS)
    if row["type"] == MONEY_IN:
        amount = -amount  # Plaid convention: money in is negative
    return EvalTransaction(
        plaid_transaction_id=f"berka-{row['trans_id']}",
        account_id=f"berka:{row['account_id']}",
        amount=amount,
        currency="CZK",
        category=category(row["operation"], row["k_symbol"]),
        day=date.fromisoformat(row["date"]),
        raw={
            "source": "berka",
            "trans_id": int(row["trans_id"]),
            "type": row["type"],
            "operation": row["operation"],
            "k_symbol": row["k_symbol"],
        },
    )


def read(directory: str, limit: int | None = None) -> Iterator[tuple[EvalTransaction, None]]:
    """Yield (transaction, None) in date order. None: there's no label."""
    with open(Path(directory) / TRANS_FILE, newline="", encoding="utf-8") as f:
        rows = csv.DictReader(f, delimiter="\t")
        txns = [to_transaction(row) for row in rows]
    txns.sort(key=lambda t: (t.day, t.plaid_transaction_id))
    for t in txns[:limit]:
        yield t, None

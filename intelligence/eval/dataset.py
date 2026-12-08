"""What every evaluation dataset is converted into."""
from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass(frozen=True)
class EvalTransaction:
    """One dataset row, shaped like a row of the transactions table.

    amount follows Plaid's sign convention: positive is money out, negative
    is money in. The rules use the absolute value either way.
    """
    plaid_transaction_id: str
    account_id: str
    amount: Decimal
    currency: str
    category: str
    day: date
    raw: dict

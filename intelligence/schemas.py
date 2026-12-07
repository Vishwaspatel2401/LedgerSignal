"""Pydantic model for the Go -> Python Kafka event.

The source of truth is schemas/normalized_transaction_event.v2.json.
intelligence/tests/test_event_contract.py fails if this model drifts from it.
"""
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, field_validator


class NormalizedTransactionEvent(BaseModel):
    # Mirrors the schema's additionalProperties: false.
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[2]
    event_type: Literal["added", "modified", "removed"]
    account_id: str
    plaid_transaction_id: str
    amount: Decimal
    currency: str
    pending: bool
    pending_transaction_id: str | None  # required, but may be null
    timestamp: datetime
    raw_payload: dict[str, Any]

    @field_validator("amount", mode="before")
    @classmethod
    def amount_must_be_string(cls, value: Any) -> Any:
        # Pydantic would quietly turn a float into a Decimal, which hides the
        # exact bug we're fixing. Refuse anything that isn't a string.
        if not isinstance(value, str):
            raise ValueError("amount must be a decimal string, not a number")
        return value
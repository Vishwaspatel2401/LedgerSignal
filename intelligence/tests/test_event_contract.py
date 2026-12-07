import json
from decimal import Decimal
from pathlib import Path

import jsonschema
import pytest
from pydantic import ValidationError

from intelligence.schemas import NormalizedTransactionEvent

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA = json.loads((REPO_ROOT / "schemas/normalized_transaction_event.v2.json").read_text())
FIXTURE = json.loads((REPO_ROOT / "schemas/fixtures/event_v2.json").read_text())
VALIDATOR = jsonschema.Draft202012Validator(SCHEMA)


def test_fixture_matches_schema():
    VALIDATOR.validate(FIXTURE)


def test_model_fields_match_schema_exactly():
    assert set(NormalizedTransactionEvent.model_fields) == set(SCHEMA["properties"])


def test_model_parses_fixture_with_exact_amount():
    event = NormalizedTransactionEvent.model_validate(FIXTURE)
    assert isinstance(event.amount, Decimal)
    assert event.amount == Decimal("42.10")


def test_float_amount_rejected_by_both_schema_and_model():
    bad = {**FIXTURE, "amount": 42.1}
    with pytest.raises(jsonschema.ValidationError):
        VALIDATOR.validate(bad)
    with pytest.raises(ValidationError):
        NormalizedTransactionEvent.model_validate(bad)


def test_old_v1_field_is_rejected():
    bad = {**FIXTURE, "normalized_amount": 42.1}
    with pytest.raises(ValidationError):
        NormalizedTransactionEvent.model_validate(bad)
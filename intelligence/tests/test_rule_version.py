"""Every score says which version of the rules made it, and the before/after
report compares them without changing anything."""
import ast
import hashlib
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from intelligence import risk_engine
from intelligence.consumer import save_assessment
from intelligence.eval.rules_report import Planted, Row, Scored, compare, render
from intelligence.rescore import rescore
from intelligence.risk_engine import RULES_VERSION, RiskAssessment, score_transaction_id
from intelligence.tests.test_removed_transactions import add_txn
from intelligence.tests.test_rescore import CORRECT_BIG, D, add_signal, setup_account, signal

# The code of risk_engine.py, without comments and docstrings.
FINGERPRINT = "1c68abb528771b8d"


def fingerprint() -> str:
    tree = ast.parse(Path(risk_engine.__file__).read_text())
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(node) is not None:
            node.body = node.body[1:] or [ast.Pass()]
    return hashlib.sha256(ast.unparse(tree).encode()).hexdigest()[:16]


def test_changing_the_rules_means_deciding_on_a_version():
    """Fails on any change to the rules' code. If scores or reasons can come
    out differently, add 1 to RULES_VERSION. Then update FINGERPRINT."""
    assert fingerprint() == FINGERPRINT


def test_a_score_carries_the_version_and_it_is_stored(db_session):
    setup_account(db_session)
    assessment = score_transaction_id(db_session, "big")
    assert assessment.rule_version == RULES_VERSION
    save_assessment(db_session, "big", assessment)
    assert signal(db_session, "big").rule_version == RULES_VERSION


def test_same_result_under_new_rules_updates_the_version_and_keeps_the_summary(db_session):
    setup_account(db_session)
    add_signal(db_session, "big", *map(str, CORRECT_BIG[:2]), CORRECT_BIG[2])
    result = RiskAssessment(40.0, "MEDIUM", CORRECT_BIG[2], rule_version=99)
    save_assessment(db_session, "big", result)
    s = signal(db_session, "big")
    assert (s.rule_version, s.risk_summary) == (99, "old summary")


def test_rescore_records_the_version_on_every_row(db_session):
    setup_account(db_session)
    add_signal(db_session, "big", *map(str, CORRECT_BIG[:2]), CORRECT_BIG[2])  # already right
    db_session.commit()
    rescore(db_session, dry_run=True)
    assert signal(db_session, "big").rule_version is None
    rescore(db_session)
    assert signal(db_session, "big").rule_version == RULES_VERSION


def test_planted_anomaly_is_found_whatever_its_capitals():
    score = Scored(0.0, "LOW", (), None)
    row = Row("item-1", "Delta", "Delta Air Lines", Decimal("640.00"), D, score, score)
    assert Planted("item-1", "DELTA AIR LINES", D, Decimal("640.0")).matches(row)
    assert not Planted("item-1", "DELTA AIR LINES", D, Decimal("641.0")).matches(row)


def test_report_compares_without_writing(db_session):
    setup_account(db_session)
    add_signal(db_session, "big", "15.00", "LOW", ["First transaction in category 'X' for this account"])
    add_txn(db_session, "elsewhere", "60.00", day=D, item="item-2", account="acct-2")
    add_signal(db_session, "elsewhere", "0.00", "LOW", [])
    db_session.commit()

    rows = compare(db_session)
    big = next(r for r in rows if r.amount == Decimal("60.00") and r.item_id == "item-1")
    assert (big.before.level, big.before.version) == ("LOW", None)
    assert (big.after.level, big.after.version) == ("MEDIUM", RULES_VERSION)
    assert signal(db_session, "big").risk_level == "LOW"  # only looked

    report = render(rows, [
        Planted("item-1", "", D, Decimal("60.00")),
        Planted("item-1", "", D - timedelta(days=400), Decimal("60.00")),  # no longer in the data
    ])
    assert "| , $60.00 | 1 | 0 | 1 |" in report
    assert "not recorded (7)" in report

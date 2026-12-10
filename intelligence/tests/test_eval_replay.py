"""The real-data evaluation: dataset conversion, the reference rules, metrics.

The full replays need the datasets (IEEE-CIS's 124 MB Kaggle zip, Berka's export), so they aren't run here. These
tests pin down the pieces they're built from, with tiny made-up inputs.
"""
import csv
import io
import uuid
import zipfile
from datetime import date, timedelta
from decimal import Decimal

from intelligence.eval import berka, ieee_cis, reference_rules
from intelligence.eval.metrics import confusion
from intelligence.eval.replay import event_for
from intelligence.models import Transaction
from intelligence.risk_engine import score_transaction_id
from intelligence.schemas import NormalizedTransactionEvent

HEADER = ["TransactionID", "isFraud", "TransactionDT", "TransactionAmt", "ProductCD", "card1", "addr1", "D1"]


def row(**overrides):
    base = {"TransactionID": "2987000", "isFraud": "0", "TransactionDT": "86400",
            "TransactionAmt": "68.5", "ProductCD": "W", "card1": "13926", "addr1": "315.0", "D1": "14.0"}
    return {**base, **overrides}


# --- ieee_cis ----------------------------------------------------------------

def test_converts_a_row():
    txn, fraud = ieee_cis.to_transaction(row(TransactionDT=str(10 * 86400 + 3600)))

    assert txn.plaid_transaction_id == "ieee-2987000"
    assert txn.amount == Decimal("68.50")
    assert txn.category == "W"
    assert txn.day == ieee_cis.START_DATE + timedelta(days=10)
    # card start day = transaction day (10) - D1 (14)
    assert txn.account_id == "ieee:13926:315:-4"
    assert fraud is False


def test_same_card_on_later_days_stays_one_account():
    # D1 grows by one per day, so day - D1 stays the same: one customer.
    a, _ = ieee_cis.to_transaction(row(TransactionDT=str(20 * 86400), D1="30.0"))
    b, _ = ieee_cis.to_transaction(row(TransactionDT=str(25 * 86400), D1="35.0"))
    assert a.account_id == b.account_id


def test_missing_address_or_card_start_is_kept_not_dropped():
    txn, _ = ieee_cis.to_transaction(row(addr1="", D1=""))
    assert txn.account_id == "ieee:13926:na:na"


def test_amount_is_rounded_to_cents():
    txn, _ = ieee_cis.to_transaction(row(TransactionAmt="57.955"))
    assert txn.amount == Decimal("57.96")


def test_label_is_returned_but_never_stored_with_the_transaction():
    txn, fraud = ieee_cis.to_transaction(row(isFraud="1"))
    assert fraud is True
    assert "isFraud" not in txn.raw
    assert "isFraud" not in str(event_for(txn))


def test_reads_straight_from_the_zip(tmp_path):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=HEADER)
    writer.writeheader()
    for i in range(5):
        writer.writerow(row(TransactionID=str(i), isFraud=str(i % 2)))
    path = tmp_path / "ieee.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(ieee_cis.MEMBER, out.getvalue())

    rows = list(ieee_cis.read(str(path), limit=3))

    assert [t.plaid_transaction_id for t, _ in rows] == ["ieee-0", "ieee-1", "ieee-2"]
    assert [fraud for _, fraud in rows] == [False, True, False]


def test_published_event_passes_the_v2_contract():
    txn, _ = ieee_cis.to_transaction(row())
    event = NormalizedTransactionEvent.model_validate(event_for(txn))
    assert event.amount == Decimal("68.50")
    assert event.timestamp.date() == txn.day


# --- reference rules vs the real engine --------------------------------------

D = date(2018, 1, 10)


def eval_txn(pid, amount, day, account="acct-a", category="W"):
    return ieee_cis.EvalTransaction(pid, account, Decimal(amount), "USD", category, day, {})


# Each scenario is one rule (or a boundary of one). The amount rule needs
# MIN_AMOUNT_HISTORY (5) earlier transactions, so most accounts start with 5.
SCENARIO = [
    # acct-a: five earlier 10.00s in category W.
    *[eval_txn(f"a-{i}", "10.00", D - timedelta(days=5 - i)) for i in range(5)],
    eval_txn("a-exactly-3x", "30.00", D),               # medium amount, boundary
    # A category the account has never used has no history of its own, so
    # it's compared with all its outgoing transactions instead: 5x those.
    eval_txn("a-exactly-5x", "50.00", D, category="C"),  # high amount + new category
    # acct-b: five on one day -> velocity for all five; the first day also
    # means "new category" for each.
    *[eval_txn(f"b-{i}", "5.00", D, account="acct-b") for i in range(5)],
    # acct-c: a big same-day purchase must not count in the average.
    *[eval_txn(f"c-{i}", "20.00", D - timedelta(days=i + 1), account="acct-c") for i in range(5)],
    eval_txn("c-huge", "9000.00", D, account="acct-c"),
    eval_txn("c-target", "59.99", D, account="acct-c"),  # just under 3x
    # acct-d: the case the full replay found (ieee-3358868). 34.00 over 6
    # transactions averages 5.666..., and 17.00 is exactly 3x that. Dividing
    # by Postgres's rounded average gave 2.99999999999999998x: not flagged.
    *[eval_txn(f"d-{i}", amt, D - timedelta(days=1), account="acct-d")
      for i, amt in enumerate(["4.00", "5.00", "5.00", "6.00", "6.00", "8.00"])],
    eval_txn("d-exactly-3x-repeating", "17.00", D, account="acct-d"),
    # acct-e: money in and money out don't mix (decision 59). Six 1.00
    # interest credits (money in is negative, as in Plaid) and five 100.00
    # payments.
    *[eval_txn(f"e-interest-{i}", "-1.00", D - timedelta(days=20 - i), account="acct-e")
      for i in range(6)],
    *[eval_txn(f"e-pay-{i}", "100.00", D - timedelta(days=10 - i), account="acct-e") for i in range(5)],
    eval_txn("e-pay-normal", "150.00", D, account="acct-e"),   # 1.5x payments
    eval_txn("e-deposit-6x", "-6.00", D, account="acct-e"),    # 6x deposits
    eval_txn("e-zero", "0.00", D, account="acct-e"),           # no direction
    # acct-f: the first deposit has no earlier deposits of its own, so it's
    # compared with everyone's: acct-e's six 1.00 credits (decision 67).
    *[eval_txn(f"f-pay-{i}", "10.00", D - timedelta(days=i + 1), account="acct-f")
      for i in range(5)],
    eval_txn("f-first-deposit", "-100.00", D, account="acct-f"),
    # acct-g: Berka in miniature (decision 60). Twenty 5.00 monthly fees and
    # six 1,000.00 cash withdrawals, all money out. One outgoing average is
    # 234.62, so an ordinary withdrawal looked 4.3x; each against its own
    # category, the withdrawal is 1x and a 30.00 fee is 6x.
    *[eval_txn(f"g-fee-{i}", "5.00", D - timedelta(days=40 - i), account="acct-g", category="FEES")
      for i in range(20)],
    *[eval_txn(f"g-cash-{i}", "1000.00", D - timedelta(days=15 - i), account="acct-g", category="CASH")
      for i in range(6)],
    eval_txn("g-cash-normal", "1000.00", D, account="acct-g", category="CASH"),
    eval_txn("g-fee-6x", "30.00", D, account="acct-g", category="FEES"),
    # acct-h: two earlier transactions aren't enough to say what's typical.
    *[eval_txn(f"h-{i}", "10.00", D - timedelta(days=i + 1), account="acct-h") for i in range(2)],
    eval_txn("h-big", "100.00", D, account="acct-h"),
    # acct-i: a brand-new account whose very first purchase is huge. Its own
    # history can't say anything; everyone's earlier W purchases can.
    eval_txn("i-first-huge", "5000.00", D, account="acct-i"),
    # acct-j: a category nobody has used before, so there's no one to
    # compare with either.
    eval_txn("j-first-unknown", "5000.00", D, account="acct-j", category="NOBODY"),
]


def test_reference_rules_agree_with_the_engine(db_session):
    for t in SCENARIO:
        db_session.add(Transaction(
            id=uuid.uuid4(), item_id="item-1", account_id=t.account_id,
            plaid_transaction_id=t.plaid_transaction_id, raw_payload={}, amount=t.amount,
            iso_currency_code="USD", category=t.category, transaction_date=t.day, pending=False,
        ))
    db_session.flush()

    reference = reference_rules.score_all(SCENARIO)

    for t in SCENARIO:
        engine = score_transaction_id(db_session, t.plaid_transaction_id)
        expected = reference[t.plaid_transaction_id]
        assert (engine.score, engine.level) == (expected.score, expected.level), t.plaid_transaction_id
        assert reference_rules.rules_in(engine.score, engine.reasons) == expected.rules, t.plaid_transaction_id


def test_reference_rules_scenario_results():
    # The agreement test above only proves both sides match. This pins what
    # they match on, so a bug shared by both still fails here.
    r = reference_rules.score_all(SCENARIO)
    R = reference_rules

    assert r["a-0"].rules == {R.NEW_CATEGORY} and r["a-0"].level == "LOW"
    assert r["a-exactly-3x"].rules == {R.AMOUNT_MEDIUM} and r["a-exactly-3x"].level == "MEDIUM"
    assert r["a-exactly-5x"].rules == {R.AMOUNT_HIGH, R.NEW_CATEGORY} and r["a-exactly-5x"].level == "HIGH"
    assert r["b-0"].rules == {R.VELOCITY, R.NEW_CATEGORY} and r["b-0"].score == 40
    assert r["c-huge"].rules == {R.AMOUNT_HIGH}
    assert r["c-target"].rules == set()  # 59.99 / 20.00 < 3; the same-day 9000 isn't history
    assert r["d-exactly-3x-repeating"].rules == {R.AMOUNT_MEDIUM}
    # Money in and money out each against their own history (decision 59).
    assert r["e-pay-normal"].rules == set()
    assert r["e-deposit-6x"].rules == {R.AMOUNT_HIGH}
    assert r["e-zero"].rules == set()
    # Everyone's earlier deposits: 1.00 each, so 100.00 is 100x (decision 67).
    assert r["f-first-deposit"].rules == {R.AMOUNT_POPULATION} and r["f-first-deposit"].score == 20
    # Each kind of transaction against its own kind, and enough history (decision 60).
    assert r["g-cash-normal"].rules == set()        # was MEDIUM: 1000 / 234.62 = 4.3x
    assert r["g-fee-6x"].rules == {R.AMOUNT_HIGH}   # was nothing: 30 / 234.62
    # Two of its own aren't enough (it was HIGH: 10x, from 2 transactions);
    # against everyone's 75 earlier W purchases it's 3.7x (decision 67).
    assert r["h-big"].rules == {R.AMOUNT_POPULATION} and r["h-big"].level == "MEDIUM"
    # Everyone's average only ever adds the medium score, even at 100x and
    # with a new category on top: 20 + 15, MEDIUM, never HIGH.
    assert r["i-first-huge"].rules == {R.AMOUNT_POPULATION, R.NEW_CATEGORY}
    assert r["i-first-huge"].score == 35 and r["i-first-huge"].level == "MEDIUM"
    assert r["j-first-unknown"].rules == {R.NEW_CATEGORY}


def test_account_definition_changes_the_answer():
    # Two customers sharing a card1-like key look like one busy account.
    txns = [eval_txn(f"x-{i}", "5.00", D, account=f"acct-{i % 2}") for i in range(6)]
    separate = reference_rules.score_all(txns)
    merged = reference_rules.score_all(txns, lambda t: "same")
    assert all(reference_rules.VELOCITY not in separate[t.plaid_transaction_id].rules for t in txns)
    assert all(reference_rules.VELOCITY in merged[t.plaid_transaction_id].rules for t in txns)


# --- metrics -----------------------------------------------------------------

def test_confusion_numbers():
    # flagged: 4 (3 fraud); fraud overall: 5 of 20
    pairs = [(True, True)] * 3 + [(True, False)] + [(False, True)] * 2 + [(False, False)] * 14
    c = confusion(pairs)
    assert (c.flagged, c.true_positives, c.total, c.total_fraud) == (4, 3, 20, 5)
    assert c.precision == 0.75
    assert c.recall == 0.6
    assert c.base_rate == 0.25
    assert c.lift == 3.0


def test_confusion_with_nothing_flagged_is_zero_not_an_error():
    c = confusion([(False, True), (False, False)])
    assert c.precision == 0.0 and c.lift == 0.0


# --- berka -------------------------------------------------------------------

BERKA_HEADER = ["trans_id", "account_id", "date", "type", "operation", "amount", "balance",
                "k_symbol", "bank", "account"]


def berka_row(**overrides):
    base = {"trans_id": "5", "account_id": "1", "date": "1995-04-13", "type": "PRIJEM",
            "operation": "PREVOD Z UCTU", "amount": "3679", "balance": "4679",
            "k_symbol": "NULL", "bank": "AB", "account": "41403269"}
    return {**base, **overrides}


def test_berka_money_in_is_negative_like_plaid():
    credit = berka.to_transaction(berka_row())
    debit = berka.to_transaction(berka_row(type="VYDAJ", operation="PREVOD NA UCET"))
    withdrawal = berka.to_transaction(berka_row(type="VYBER", operation="VYBER"))

    assert credit.amount == Decimal("-3679.00")
    assert debit.amount == Decimal("3679.00")
    assert withdrawal.amount == Decimal("3679.00")
    assert credit.currency == "CZK"
    assert credit.account_id == "berka:1"
    assert credit.plaid_transaction_id == "berka-5"
    assert credit.day == date(1995, 4, 13)


def test_berka_purpose_wins_over_operation():
    # A household bill paid by transfer is a household bill, not "a transfer".
    assert berka.category("PREVOD NA UCET", "SIPO") == "HOUSEHOLD_BILLS"
    assert berka.category("PREVOD NA UCET", " ") == "TRANSFER_OUT"   # blank purpose
    assert berka.category("NULL", "UROK") == "INTEREST_EARNED"       # interest has no operation
    assert berka.category("VYBER", "SANKC. UROK") == "PENALTY_INTEREST"
    assert berka.category("NULL", "NULL") == "OTHER"


def test_berka_reads_in_date_order(tmp_path):
    with open(tmp_path / berka.TRANS_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=BERKA_HEADER, delimiter="\t")
        writer.writeheader()
        writer.writerow(berka_row(trans_id="1", date="1996-01-02"))
        writer.writerow(berka_row(trans_id="2", date="1995-01-01"))
        writer.writerow(berka_row(trans_id="3", date="1995-06-01"))

    ids = [t.plaid_transaction_id for t, label in berka.read(str(tmp_path), limit=2)]

    assert ids == ["berka-2", "berka-3"]


def test_berka_event_passes_the_v2_contract():
    event = NormalizedTransactionEvent.model_validate(event_for(berka.to_transaction(berka_row())))
    assert event.amount == Decimal("-3679.00")
    assert event.currency == "CZK"

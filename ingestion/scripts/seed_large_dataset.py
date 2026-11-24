#!/usr/bin/env python3
"""Links several Plaid Sandbox items seeded with a full year of realistic,
varied transaction history each — enough volume and category spread to
actually evaluate the risk engine's (intelligence/risk_engine.py) accuracy,
not just confirm it runs.

Three personas:
  - "salaried": biweekly salary + regular bills/groceries/dining. Mostly
    unremarkable — a baseline for what the risk engine should mostly leave LOW.
  - "gig": irregular gig-platform income (Uber/DoorDash/Lyft) instead of a
    salary, plus everyday spending. Tests income classification on messier,
    non-fixed-cadence income.
  - "anomaly": the same baseline as "salaried", plus a handful of *known*,
    deliberately injected anomalies (a large one-off purchase, a same-day
    velocity burst, a first-ever category). Because we know exactly which
    transactions are anomalous and why, this is the one that actually lets
    you measure precision/recall against risk_signals afterward, instead of
    just eyeballing whether HIGH flags look plausible.

Plaid infers merchant/category the same way it does for real transactions —
from the description text — so no category field is set explicitly here.

Usage: ./seed_large_dataset.py [base_url]
  base_url defaults to http://localhost:8080

Writes ground_truth.json next to this script: which persona got which
item_id, and the description/date/amount of every deliberately injected
anomaly, so you can join against risk_signals by merchant_name + date +
amount afterward.
"""
import json
import random
import sys
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"
TODAY = date.today()
SCRIPT_DIR = Path(__file__).resolve().parent

random.seed(1234)  # reproducible: rerunning without editing the personas below regenerates the same dataset

GROCERIES = ["TRADER JOE'S #412", "WHOLE FOODS MARKET", "SAFEWAY #2210", "KROGER #558"]
DINING = ["CHIPOTLE ONLINE", "STARBUCKS #2291", "PANERA BREAD", "SWEETGREEN", "MCDONALD'S #4471"]
GAS = ["SHELL OIL 5729", "CHEVRON 00234", "COSTCO GAS #112"]
RETAIL = ["AMAZON MKTPLACE", "TARGET T-1234", "CVS PHARMACY", "WALGREENS #998"]
RECURRING_BILLS = [
    ("RENT PAYMENT - PARKVIEW APTS", 1400.00, 1),   # (description, amount, day-of-month)
    ("COMCAST CABLE", 89.99, 5),
    ("VERIZON WIRELESS", 65.00, 8),
    ("NETFLIX.COM", 15.49, 12),
    ("SPOTIFY USA", 10.99, 14),
]
GIG_PLATFORMS = [
    ("UBER EATS TRIP PAYOUT", 60, 220),
    ("DOORDASH DASHER PAY", 50, 200),
    ("LYFT DRIVER EARNINGS", 80, 260),
]


def daterange_months(months_back: int):
    """Yields each date from `months_back` months ago through today."""
    start = TODAY - timedelta(days=30 * months_back)
    d = start
    while d <= TODAY:
        yield d
        d += timedelta(days=1)


def txn(d: date, amount: float, description: str) -> dict:
    iso = d.isoformat()
    return {"date_transacted": iso, "date_posted": iso, "amount": round(amount, 2), "description": description}


def build_baseline_spending(months_back: int) -> list[dict]:
    """Recurring bills + randomized groceries/dining/gas/retail — the
    unremarkable backbone shared by the "salaried" and "anomaly" personas."""
    out = []
    for d in daterange_months(months_back):
        if d.day in {day for _, _, day in RECURRING_BILLS}:
            for desc, amount, day in RECURRING_BILLS:
                if d.day == day:
                    out.append(txn(d, amount, desc))
        # Sparse random day-to-day spending — not every day has activity.
        if random.random() < 0.35:
            desc = random.choice(GROCERIES + DINING + GAS + RETAIL)
            amount = round(random.uniform(6, 130), 2)
            out.append(txn(d, amount, desc))
    return out


def build_salary(months_back: int) -> list[dict]:
    out = []
    d = TODAY - timedelta(days=30 * months_back)
    # Land paydays on the 1st/15th-ish, biweekly, for `months_back` months.
    while d <= TODAY:
        out.append(txn(d, -3200.00, "ACME CORP PAYROLL"))
        d += timedelta(days=14)
    return out


def build_gig_income(months_back: int) -> list[dict]:
    out = []
    for d in daterange_months(months_back):
        # 2-4 payouts/week on average, not a fixed schedule — gig income is messy.
        if random.random() < 0.4:
            desc, lo, hi = random.choice(GIG_PLATFORMS)
            out.append(txn(d, -round(random.uniform(lo, hi), 2), desc))
    return out


def build_anomalies() -> tuple[list[dict], list[dict]]:
    """Returns (transactions, ground_truth_entries) for deliberately injected,
    known-anomalous activity — the whole point of the "anomaly" persona."""
    burst_day = TODAY - timedelta(days=10)
    large_purchase_day = TODAY - timedelta(days=25)
    new_category_day = TODAY - timedelta(days=40)

    txns = [
        txn(large_purchase_day, 1850.00, "LUXURY WATCH BOUTIQUE"),
        txn(new_category_day, 640.00, "DELTA AIR LINES"),
    ]
    reasons = [
        "amount ~15-20x the account's typical spend -> should trip LARGE_AMOUNT_HIGH",
        "account's first-ever travel purchase -> should trip NEW_CATEGORY",
    ]
    # Same-day velocity burst: 6 small transactions on one day.
    burst_merchants = random.sample(GROCERIES + DINING + GAS + RETAIL, 6)
    for m in burst_merchants:
        txns.append(txn(burst_day, round(random.uniform(8, 40), 2), m))
    reasons.append(f"6 transactions on {burst_day.isoformat()} -> should trip VELOCITY (threshold is 5/day)")

    ground_truth = [
        {"description": t["description"], "date": t["date_transacted"], "amount": t["amount"], "expected": r}
        for t, r in zip(txns[:2], reasons[:2])
    ]
    ground_truth.append(
        {
            "description": f"{len(burst_merchants)} transactions on {burst_day.isoformat()}",
            "date": burst_day.isoformat(),
            "amount": None,
            "expected": reasons[2],
        }
    )
    return txns, ground_truth


def post(path: str, payload: dict) -> dict:
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        f"{BASE_URL}{path}", data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"POST {path} failed: {e.code} {e.read().decode()}") from e


def link_and_sync(persona: str, transactions: list[dict], starting_balance: float) -> str:
    print(f"[{persona}] linking {len(transactions)} transactions...")
    link_resp = post(
        "/dev/sandbox-link/custom",
        {"starting_balance": starting_balance, "transactions": transactions},
    )
    item_id = link_resp["item_id"]

    sync_resp = post(f"/dev/sync-transactions?item_id={item_id}", {})
    print(f"[{persona}] item_id={item_id} stored={sync_resp.get('stored')} has_more={sync_resp.get('has_more')}")
    return item_id


def main() -> None:
    months_back = 12
    # Plaid Sandbox custom users silently truncate/sample down oversized
    # transaction lists (observed: 216/347/200 submitted -> 55/80/54 stored,
    # each with has_more:false, i.e. Plaid considers that the complete set).
    # For "anomaly" specifically that's dangerous — a sampled-out anomaly
    # means a false "the risk engine missed it" reading — so it gets a much
    # shorter baseline to stay comfortably under whatever the real cap is,
    # keeping every deliberately injected anomaly close to guaranteed to land.
    anomaly_months_back = 3
    ground_truth: dict = {"personas": {}, "anomalies": []}

    salaried_txns = build_baseline_spending(months_back) + build_salary(months_back)
    ground_truth["personas"]["salaried"] = link_and_sync("salaried", salaried_txns, starting_balance=4500)

    gig_txns = build_baseline_spending(months_back) + build_gig_income(months_back)
    ground_truth["personas"]["gig"] = link_and_sync("gig", gig_txns, starting_balance=1200)

    anomaly_extra, anomaly_ground_truth = build_anomalies()
    anomaly_txns = build_baseline_spending(anomaly_months_back) + build_salary(anomaly_months_back) + anomaly_extra
    ground_truth["personas"]["anomaly"] = link_and_sync("anomaly", anomaly_txns, starting_balance=4500)
    ground_truth["anomalies"] = anomaly_ground_truth

    out_path = SCRIPT_DIR / "ground_truth.json"
    out_path.write_text(json.dumps(ground_truth, indent=2))
    print(f"\nWrote {out_path} — use it to check which HIGH/MEDIUM flags the risk engine actually caught.")


if __name__ == "__main__":
    main()

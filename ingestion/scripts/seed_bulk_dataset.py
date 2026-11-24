#!/usr/bin/env python3
"""Links ~30 separate Plaid Sandbox custom-user accounts to build a
couple-thousand-transaction dataset for volume-testing the risk engine
(intelligence/risk_engine.py) — not just confirming it runs, but measuring
its actual false-positive and true-positive rate.

Why 30 separate accounts instead of a few big ones: Plaid Sandbox custom
users silently sample large submissions back down to roughly 50-80
transactions per account regardless of how many are submitted (see
docs/caveats.md) — so real volume has to come from account count, not
per-account size.

Composition:
  - 8 "salaried" accounts  - biweekly salary + regular bills/spending
  - 8 "gig" accounts       - irregular gig-platform income + spending
  - 6 "mixed" accounts     - both salary and gig income
  - 8 "anomaly" accounts   - a small, tight baseline (proven to survive
    Plaid's sampling intact) plus 3 deliberately injected, known anomalies
    each (a large one-off purchase, a same-day velocity burst, a first-ever
    category) - this is the labeled subset that makes "accuracy" measurable
    rather than just eyeballed.

All 34 non-anomaly + anomaly accounts are linked first (fast), then synced
in repeated rounds, since Plaid generates a custom user's transaction
history asynchronously and needs anywhere from ~15s to ~90s per account -
round-robining across all of them at once is far faster than waiting out
each one serially.

Writes bulk_ground_truth.json: every account's item_id, how many
transactions were submitted vs. actually stored, and the injected-anomaly
list for the "anomaly" accounts.

Usage: ./seed_bulk_dataset.py [base_url]
  base_url defaults to http://localhost:8080
"""
import importlib.util
import json
import sys
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent

# Reuse seed_large_dataset.py's building blocks (baseline spending, salary,
# gig income, anomaly injection, and the post()/link_and_sync() HTTP helpers)
# instead of duplicating them.
_spec = importlib.util.spec_from_file_location("seed_large_dataset", SCRIPT_DIR / "seed_large_dataset.py")
seedlib = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(seedlib)

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"


def build_salaried(months_back: int) -> list[dict]:
    return seedlib.build_baseline_spending(months_back) + seedlib.build_salary(months_back)


def build_gig(months_back: int) -> list[dict]:
    return seedlib.build_baseline_spending(months_back) + seedlib.build_gig_income(months_back)


def build_mixed(months_back: int) -> list[dict]:
    return (
        seedlib.build_baseline_spending(months_back)
        + seedlib.build_salary(months_back)
        + seedlib.build_gig_income(months_back)
    )


def build_anomaly_account() -> tuple[list[dict], list[dict]]:
    # 3-month baseline, not 12 - proven (docs/caveats.md) to keep every
    # injected anomaly intact instead of risking Plaid sampling one away.
    extra, ground_truth = seedlib.build_anomalies()
    txns = seedlib.build_baseline_spending(3) + seedlib.build_salary(3) + extra
    return txns, ground_truth


def build_accounts() -> list[dict]:
    accounts = []
    for i in range(8):
        accounts.append({"label": f"salaried-{i}", "transactions": build_salaried(12), "starting_balance": 4500})
    for i in range(8):
        accounts.append({"label": f"gig-{i}", "transactions": build_gig(12), "starting_balance": 1200})
    for i in range(6):
        accounts.append({"label": f"mixed-{i}", "transactions": build_mixed(12), "starting_balance": 3000})
    for i in range(8):
        txns, anomalies = build_anomaly_account()
        accounts.append(
            {"label": f"anomaly-{i}", "transactions": txns, "starting_balance": 4500, "anomalies": anomalies}
        )
    return accounts


def link_all(accounts: list[dict]) -> None:
    for acc in accounts:
        resp = seedlib.post(
            "/dev/sandbox-link/custom",
            {"starting_balance": acc["starting_balance"], "transactions": acc["transactions"]},
        )
        acc["item_id"] = resp["item_id"]
        print(f"linked {acc['label']:14s} item_id={acc['item_id']} submitted={len(acc['transactions'])}")
        time.sleep(0.3)  # be polite to Plaid Sandbox rather than firing 30 link calls back-to-back


def sync_all_with_retry(accounts: list[dict], max_rounds: int = 8, wait_seconds: int = 15) -> None:
    """Plaid generates a custom user's history asynchronously; round-robins
    across every not-yet-ready account instead of waiting out each one
    serially, since they're all being prepared concurrently on Plaid's side."""
    pending = list(accounts)
    for round_num in range(1, max_rounds + 1):
        if not pending:
            break
        still_pending = []
        for acc in pending:
            resp = seedlib.post(f"/dev/sync-transactions?item_id={acc['item_id']}", {})
            stored = resp.get("stored", 0)
            if stored > 0:
                acc["stored"] = stored
                print(f"[round {round_num}] {acc['label']:14s} ready -> stored={stored}")
            else:
                still_pending.append(acc)
        pending = still_pending
        if pending:
            print(f"[round {round_num}] {len(pending)} account(s) still generating, waiting {wait_seconds}s...")
            time.sleep(wait_seconds)

    for acc in pending:
        acc["stored"] = 0
        print(f"WARNING: {acc['label']} never returned data after {max_rounds} rounds — check it manually")


def main() -> None:
    accounts = build_accounts()
    total_submitted = sum(len(a["transactions"]) for a in accounts)
    print(f"Built {len(accounts)} accounts, {total_submitted} transactions submitted in total.\n")

    link_all(accounts)
    print()
    sync_all_with_retry(accounts)

    total_stored = sum(a.get("stored", 0) for a in accounts)
    print(f"\nDone: {total_stored} transactions actually stored across {len(accounts)} accounts.")

    ground_truth = {
        "accounts": [
            {
                "label": a["label"],
                "item_id": a["item_id"],
                "submitted": len(a["transactions"]),
                "stored": a.get("stored", 0),
                "anomalies": a.get("anomalies", []),
            }
            for a in accounts
        ]
    }
    out_path = SCRIPT_DIR / "bulk_ground_truth.json"
    out_path.write_text(json.dumps(ground_truth, indent=2))
    print(f"Wrote {out_path}")


if __name__ == "__main__":
    main()

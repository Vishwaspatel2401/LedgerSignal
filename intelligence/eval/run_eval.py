"""Runs the income-classification evaluation suite and prints real,
measured accuracy — the actual deliverable of README Section 8a's
"Categorization Evaluation Suite" add-on: back a Claude-powered feature's
accuracy claim with numbers, not vibes.

Run from the repo root (same convention as main.py / mcp_server.py):

    intelligence/venv/bin/python -m intelligence.eval.run_eval

Calls the same Enricher the worker uses, on LabeledExample objects turned
into EnrichmentInputs, rather than real rows from Postgres. No database,
Kafka or other service needs to be running.

If Claude is unavailable for an example (timeout, 429, open breaker), that
example is reported as "not measured", not counted as a wrong answer:
an outage says nothing about accuracy.
"""
from datetime import date
from decimal import Decimal

from ..claude import make_client
from ..enrichment import EnrichmentInput, Enricher, Outcome
from .labeled_examples import EXAMPLES, LabeledExample


def _input(example: LabeledExample) -> EnrichmentInput:
    # A neutral, empty risk assessment: this suite measures income
    # classification, not risk-summary quality, so every example is run as
    # if it triggered no rules at all.
    return EnrichmentInput(
        plaid_transaction_id=example.plaid_transaction_id,
        merchant_name=example.merchant_name,
        category=example.category,
        amount=Decimal(str(example.amount)),
        transaction_date=date.fromisoformat(example.transaction_date),
        risk_level="LOW",
        risk_score=Decimal("0"),
        reasons=[],
    )


def main() -> None:
    client = make_client()
    if client is None:
        print(
            "ANTHROPIC_API_KEY isn't set in intelligence/.env, so there's nothing to\n"
            "measure. Add a key first, then run this again."
        )
        return
    enricher = Enricher(client)

    rows = []
    not_measured = []
    for example in EXAMPLES:
        result = enricher.enrich(_input(example))
        if result.outcome is Outcome.UNAVAILABLE:
            not_measured.append((example, result.error))
            continue
        predicted = result.income_classification
        correct = predicted == example.expected_income_classification
        rows.append((example, predicted, correct))

    print(f"{'source':<10} {'merchant':<26} {'expected':<14} {'predicted':<14} {'ok'}")
    print("-" * 80)
    for example, predicted, correct in rows:
        mark = "yes" if correct else "NO"
        print(
            f"{example.source:<10} {example.merchant_name:<26} "
            f"{example.expected_income_classification:<14} {str(predicted):<14} {mark}"
        )

    def accuracy(subset: list[tuple[LabeledExample, str | None, bool]]) -> str:
        if not subset:
            return "n/a (no examples)"
        correct_count = sum(1 for _, _, c in subset if c)
        return f"{correct_count}/{len(subset)} ({100 * correct_count / len(subset):.0f}%)"

    real_rows = [r for r in rows if r[0].source == "real"]
    synthetic_rows = [r for r in rows if r[0].source == "synthetic"]

    print("-" * 80)
    print(f"Overall accuracy:        {accuracy(rows)}")
    print(f"Real Sandbox data only:  {accuracy(real_rows)}  <- the only claim backed by real usage")
    print(f"Synthetic examples only: {accuracy(synthetic_rows)}  <- hand-crafted, covers salary/gig_income")

    if not_measured:
        print(f"Not measured (Claude unavailable): {len(not_measured)} of {len(EXAMPLES)}")
        for example, error in not_measured:
            print(f"  {example.merchant_name}: {error}")

    print("\nPer-category breakdown:")
    categories = sorted({e.expected_income_classification for e, _, _ in rows})
    for category in categories:
        subset = [r for r in rows if r[0].expected_income_classification == category]
        print(f"  {category:<14} {accuracy(subset)}")


if __name__ == "__main__":
    main()

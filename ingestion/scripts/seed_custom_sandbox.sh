#!/usr/bin/env bash
# Links a Plaid Sandbox item seeded with one hand-picked, varied dataset —
# salary deposits, gig income, and a spread of everyday spending — instead of
# the fixed `user_good` Sandbox dataset (which has none of the former).
# Data flows through the real Plaid API and the real ingestion pipeline,
# just like any other linked item.
#
# Usage: ./seed_custom_sandbox.sh [base_url]
#   base_url defaults to http://localhost:8080

set -euo pipefail

BASE_URL="${1:-http://localhost:8080}"

# days_ago N -> YYYY-MM-DD, N days before today. BSD date (macOS default).
days_ago() {
    date -v "-${1}d" +%F
}

# Each row is "offset_in_days_ago|amount|description".
# Plaid's sign convention: negative = money in (deposit/income), positive = money out.
rows=(
    "58|-2850.00|ACME CORP PAYROLL"
    "44|-2850.00|ACME CORP PAYROLL"
    "30|-2850.00|ACME CORP PAYROLL"
    "16|-2850.00|ACME CORP PAYROLL"
    "2|-2850.00|ACME CORP PAYROLL"
    "40|-132.40|UBER EATS TRIP PAYOUT"
    "33|-98.75|DOORDASH DASHER PAY"
    "27|-156.20|UBER EATS TRIP PAYOUT"
    "19|-211.60|LYFT DRIVER EARNINGS"
    "11|-87.30|DOORDASH DASHER PAY"
    "5|-140.15|UBER EATS TRIP PAYOUT"
    "38|62.14|TRADER JOE'S #412"
    "35|48.30|SHELL OIL 5729"
    "29|15.49|NETFLIX.COM"
    "24|88.72|WHOLE FOODS MARKET"
    "21|6.75|STARBUCKS #2291"
    "17|43.99|AMAZON MKTPLACE"
    "14|22.10|CVS PHARMACY"
    "10|14.85|CHIPOTLE ONLINE"
    "7|89.99|COMCAST CABLE"
    "3|71.40|TARGET T-1234"
    "1|320.00|LOAN PAYMENT - AUTO"
)

transactions=""
for row in "${rows[@]}"; do
    IFS='|' read -r offset amount description <<< "$row"
    d="$(days_ago "$offset")"
    entry=$(printf '{"date_transacted":"%s","date_posted":"%s","amount":%s,"description":"%s"}' \
        "$d" "$d" "$amount" "$description")
    if [ -n "$transactions" ]; then
        transactions="${transactions},${entry}"
    else
        transactions="${entry}"
    fi
done

payload=$(printf '{"starting_balance":3800,"transactions":[%s]}' "$transactions")

curl -sS -X POST "${BASE_URL}/dev/sandbox-link/custom" \
    -H "Content-Type: application/json" \
    -d "$payload" | tee /dev/stderr

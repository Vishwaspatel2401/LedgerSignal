#!/usr/bin/env bash
# Checks a running deployment from outside: the site is there, the password is
# needed, and nothing is reachable that shouldn't be.
#
#   ./smoke-test.sh https://example.duckdns.org demo
#
# Asks for the password, or reads it from SITE_PASSWORD. Extra curl options can
# go in CURL_OPTS (CI uses -k, because its certificate isn't a real one).
set -uo pipefail
site="${1:?usage: smoke-test.sh https://your-site user}"
user="${2:?usage: smoke-test.sh https://your-site user}"
[ -n "${SITE_PASSWORD:-}" ] || { read -rsp "Password for $user: " SITE_PASSWORD; echo; }

failures=0
# check <what> <expected status> <path> [curl options...]
check() {
    local what="$1" want="$2" path="$3" got
    shift 3
    # shellcheck disable=SC2086 # CURL_OPTS is a list of options
    got=$(curl -s -o /dev/null -m 20 -w '%{http_code}' ${CURL_OPTS:-} "$@" "$site$path")
    if [ "$got" = "$want" ]; then
        echo "ok    $what"
    else
        echo "FAIL  $what: got $got, want $want"
        failures=$((failures + 1))
    fi
}
# The password goes in on stdin, so it isn't visible in the process list.
signed_in() { check "$@" -K - <<< "user = \"$user:$SITE_PASSWORD\""; }

check "the page needs the password" 401 /
check "the API needs the password" 401 /api/transactions
check "linking a bank needs the password" 401 /link/token -X POST
check "a forged webhook is refused by its signature" 401 /webhooks/plaid -X POST -d '{}'
signed_in "the page loads" 200 /
signed_in "both services, Postgres and Kafka are up" 200 /api/health
signed_in "transactions can be read" 200 /api/transactions
signed_in "the /dev routes don't exist outside" 404 /dev/sandbox-link -X POST
[ "$failures" -eq 0 ] || { echo "$failures failed"; exit 1; }

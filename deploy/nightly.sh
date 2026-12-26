#!/usr/bin/env bash
# The nightly job, run by cron (docs/deploy.md): back up, then add today's
# purchases to the demo. Each runs even if the other fails, and the last line
# says which did.
set -uo pipefail
cd "$(dirname "$0")" || exit 1
echo "--- $(date -u +%FT%TZ)"

failed=()
./backup.sh || failed+=(backup)
docker compose run --rm demo-day || failed+=(demo-day)

if [ ${#failed[@]} -gt 0 ]; then
    echo "nightly: FAILED: ${failed[*]}"
    exit 1
fi
echo "nightly: ok"

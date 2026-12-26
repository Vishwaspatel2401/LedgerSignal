#!/usr/bin/env bash
# Replaces the database with a backup. Everything stored since is lost.
#
#   ./restore.sh backups/ledgersignal-2026-12-20T120000Z.dump
set -euo pipefail
backup="$(realpath "${1:?which backup? see backups/}")"
cd "$(dirname "$0")"

read -rp "Replace the live database with $(basename "$backup")? Type yes: " answer
[ "$answer" = yes ] || exit 1

# The services hold connections and would write to a half-restored database.
docker compose stop ingestion intelligence
trap 'docker compose start ingestion intelligence' EXIT # also if the restore fails
# One transaction: if any of it fails, the database is left as it was.
docker compose exec -T postgres pg_restore -U ledgersignal -d ledgersignal \
    --clean --if-exists --single-transaction < "$backup"
echo "restored $(basename "$backup")"

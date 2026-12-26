#!/usr/bin/env bash
# Saves the database to deploy/backups/ and keeps the last 7 days.
#
# The backups are on the same disk as the database: they undo a mistake, not a
# lost server. Linked banks in a backup can only be used with the same
# ENCRYPTION_KEY, which is in .env and not in here.
set -euo pipefail
cd "$(dirname "$0")"
umask 077 # only this user may read them
mkdir -p backups

file="backups/ledgersignal-$(date -u +%Y-%m-%dT%H%M%SZ).dump"
# Under a temporary name until it's complete, so a failed backup is never
# mistaken for a good one.
trap 'rm -f "$file.partial"' EXIT
docker compose exec -T postgres pg_dump -U ledgersignal -Fc ledgersignal > "$file.partial"
docker compose exec -T postgres pg_restore --list < "$file.partial" > /dev/null
mv "$file.partial" "$file"

# Only after a good backup, so a week of failures can't delete the last one.
find backups -name 'ledgersignal-*.dump' -mtime +6 -delete
echo "backup: $file ($(du -h "$file" | cut -f1))"

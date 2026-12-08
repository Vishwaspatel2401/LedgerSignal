ALTER TABLE transactions DROP COLUMN IF EXISTS removed_at;
ALTER TABLE transactions DROP COLUMN IF EXISTS pending_transaction_id;
ALTER TABLE items DROP COLUMN IF EXISTS sync_cursor;
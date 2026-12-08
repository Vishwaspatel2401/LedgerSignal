-- Where this item's /transactions/sync left off. NULL means never synced,
-- so the next sync starts from the beginning of the item's history.
ALTER TABLE items ADD COLUMN sync_cursor TEXT;

-- For a posted transaction, the Plaid ID of the pending transaction it
-- replaced. No foreign key: we may never have stored the pending one.
ALTER TABLE transactions ADD COLUMN pending_transaction_id TEXT;

-- Set when Plaid lists the transaction in `removed`. Soft delete: the row
-- and its risk_signals entry are kept; live reads filter removed_at IS NULL.
ALTER TABLE transactions ADD COLUMN removed_at TIMESTAMPTZ;
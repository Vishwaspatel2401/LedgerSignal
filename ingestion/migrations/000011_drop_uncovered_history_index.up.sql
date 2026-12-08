-- 000010's covering index has the same key columns, so it serves every query
-- this one did. Keeping both would only slow down every insert.
DROP INDEX CONCURRENTLY IF EXISTS idx_transactions_account_date;

-- Every risk rule looks up one account's transactions before (or on) one
-- date. Without this index each lookup read the whole table: on the
-- 590,540-row IEEE-CIS evaluation set that was 58 ms per transaction,
-- about 10 hours for the set (see docs/bugs.md and decision 54).
--
-- CONCURRENTLY builds the index without blocking writes to the table. It
-- can't run inside a transaction, which is why it's alone in this file.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transactions_account_date
    ON transactions (account_id, transaction_date);

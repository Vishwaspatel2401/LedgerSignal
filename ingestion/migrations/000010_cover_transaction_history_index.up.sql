-- The risk rules read an account's earlier transactions: sum and count the
-- amounts, count one category, count one day. Index 000009 finds those rows,
-- but Postgres still had to fetch every one from the table to read amount,
-- category and removed_at. Rows are written in date order for all accounts,
-- so one account's history is spread over as many table pages as it has
-- rows: 626 page reads for a 675-transaction Berka account, and 4 ms a score
-- against 1 ms on short IEEE-CIS histories (see docs/bugs.md, decision 57).
--
-- INCLUDE stores those three columns in the index itself, so the rules are
-- answered from the index alone (an index-only scan): 11 page reads.
-- 000011 then drops the old index, which this one makes redundant.
--
-- CONCURRENTLY builds it without blocking writes, so it's alone in this file.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transactions_account_date_covering
    ON transactions (account_id, transaction_date)
    INCLUDE (amount, category, removed_at);

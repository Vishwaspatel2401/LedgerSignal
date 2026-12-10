-- Running totals of every account's amounts, per category, direction and
-- day, so the amount rule can fall back to "typical for everyone" when an
-- account has too little history of its own (decision 67).
--
-- Summing the transactions table instead would read every earlier row in
-- the category: about 440,000 for one IEEE-CIS category, for each of
-- 470,000 transactions that need it. This table answers the same question
-- from one row per day.
--
-- A trigger keeps it exact through every kind of write: insert, Plaid's
-- `modified` (amount, category or date changed), and `removed` (the soft
-- delete sets removed_at). Only live rows count, as in is_live().
--
-- Kept per item, not one row per day for everyone: one item's syncs already
-- take turns (the cursor row lock, decision 62), so two syncs never wait on
-- the same row here, and can't deadlock by updating two rows in opposite
-- orders. The cost is that a lookup adds up one row per item per day.
BEGIN;

-- No writes while the trigger is added and the backfill reads the table,
-- so nothing written in between is counted twice or missed.
LOCK TABLE transactions IN SHARE MODE;

CREATE TABLE category_daily_totals (
    category TEXT NOT NULL,
    money_out BOOLEAN NOT NULL,  -- Plaid: a positive amount is money out
    day DATE NOT NULL,
    item_id TEXT NOT NULL,
    total NUMERIC(18, 2) NOT NULL,  -- sum of absolute amounts
    count BIGINT NOT NULL,
    -- The lookup is one category and direction, every day before a date.
    PRIMARY KEY (category, money_out, day, item_id)
);

CREATE FUNCTION add_to_category_daily_totals(
    p_item TEXT, p_category TEXT, p_amount NUMERIC, p_day DATE, p_sign INT
) RETURNS void AS $$
BEGIN
    -- The amount rule skips zero amounts (no direction) and rows without a
    -- category, so they're never needed here.
    IF p_category IS NULL OR p_amount = 0 THEN
        RETURN;
    END IF;
    INSERT INTO category_daily_totals AS t (category, money_out, day, item_id, total, count)
    VALUES (p_category, p_amount > 0, p_day, p_item, p_sign * abs(p_amount), p_sign)
    ON CONFLICT (category, money_out, day, item_id) DO UPDATE
        SET total = t.total + EXCLUDED.total, count = t.count + EXCLUDED.count;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION transactions_to_category_daily_totals() RETURNS trigger AS $$
BEGIN
    -- An update takes the old version out and puts the new one in, which
    -- covers a changed amount, category or date, and a removal.
    IF TG_OP IN ('UPDATE', 'DELETE') AND OLD.removed_at IS NULL THEN
        PERFORM add_to_category_daily_totals(OLD.item_id, OLD.category, OLD.amount, OLD.transaction_date, -1);
    END IF;
    IF TG_OP IN ('INSERT', 'UPDATE') AND NEW.removed_at IS NULL THEN
        PERFORM add_to_category_daily_totals(NEW.item_id, NEW.category, NEW.amount, NEW.transaction_date, 1);
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER transactions_category_daily_totals
    AFTER INSERT OR UPDATE OR DELETE ON transactions
    FOR EACH ROW EXECUTE FUNCTION transactions_to_category_daily_totals();

INSERT INTO category_daily_totals (category, money_out, day, item_id, total, count)
SELECT category, amount > 0, transaction_date, item_id, sum(abs(amount)), count(*)
FROM transactions
WHERE removed_at IS NULL AND category IS NOT NULL AND amount <> 0
GROUP BY category, amount > 0, transaction_date, item_id;

COMMIT;

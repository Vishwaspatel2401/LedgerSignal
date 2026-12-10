DROP TRIGGER IF EXISTS transactions_category_daily_totals ON transactions;
DROP FUNCTION IF EXISTS transactions_to_category_daily_totals();
DROP FUNCTION IF EXISTS add_to_category_daily_totals(TEXT, TEXT, NUMERIC, DATE, INT);
DROP TABLE IF EXISTS category_daily_totals;

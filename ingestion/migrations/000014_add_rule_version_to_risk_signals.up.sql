-- Which version of the risk rules produced each score (decision 73):
-- RULES_VERSION in intelligence/risk_engine.py. NULL means the row was scored
-- before versions were recorded, so its rules aren't known.
ALTER TABLE risk_signals ADD COLUMN rule_version INTEGER;

DROP INDEX IF EXISTS risk_signals_awaiting_enrichment_idx;
ALTER TABLE risk_signals
    DROP COLUMN IF EXISTS enrichment_attempts,
    DROP COLUMN IF EXISTS enriched_at;

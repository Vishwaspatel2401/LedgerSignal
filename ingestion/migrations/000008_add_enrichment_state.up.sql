-- Claude enrichment now runs after scoring, in its own worker, not inside
-- the consumer. These columns are that worker's queue:
--   enriched_at IS NULL           -> still needs a summary
--   enrichment_attempts           -> times Claude answered with something
--                                    unusable; the worker gives up at 3.
-- An outage (timeout, 429, 5xx) never counts as an attempt: the row just
-- waits until Claude is back.
ALTER TABLE risk_signals
    ADD COLUMN enriched_at TIMESTAMPTZ,
    ADD COLUMN enrichment_attempts INT NOT NULL DEFAULT 0;

-- Rows that already have a summary are done.
UPDATE risk_signals SET enriched_at = updated_at WHERE risk_summary IS NOT NULL;

-- The worker's query is "rows still waiting". A partial index keeps it
-- cheap however many rows are already enriched.
CREATE INDEX risk_signals_awaiting_enrichment_idx
    ON risk_signals (created_at) WHERE enriched_at IS NULL;

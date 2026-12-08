-- Transactional outbox. The sync writes one row per event in the same
-- database transaction as the changes and the new cursor, so "saved" and
-- "will be published" can never disagree. A relay publishes unpublished rows
-- to Kafka in id order and then sets published_at.
CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    event_key    TEXT        NOT NULL, -- Kafka message key (account_id)
    payload      JSONB       NOT NULL, -- the NormalizedTransactionEvent
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ           -- NULL until the relay has published it
);

-- The relay's query is "unpublished rows, oldest first". A partial index
-- keeps that cheap however many published rows pile up before pruning.
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

-- Items that need a sync, kept in Postgres so a crash can't lose them
-- (decision 64). The webhook handler upserts a row before answering Plaid's
-- 200; a worker claims it, syncs the item, and deletes it. Before this, the
-- queue lived in memory: Plaid had its 200 and wouldn't resend, so a crash
-- left every queued item unsynced until its next webhook.
CREATE TABLE sync_requests (
    -- One row per item: a second webhook for an item already waiting
    -- updates its row instead of adding a job.
    item_id TEXT PRIMARY KEY REFERENCES items (item_id) ON DELETE CASCADE,
    -- +1 for every webhook. A finished sync deletes the row only if no
    -- webhook arrived while it ran; otherwise the item syncs once more.
    version BIGINT NOT NULL DEFAULT 1,
    -- When a worker may claim the row. A claim pushes it one lease ahead,
    -- and the worker renews that while it syncs, so no one else claims it.
    -- If the worker dies, the lease runs out and another worker takes over.
    -- After repeated failures it's pushed out with backoff, and finally set
    -- to 'infinity' (parked) until the next webhook for the item.
    not_before TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts INT NOT NULL DEFAULT 0,
    last_error TEXT,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_sync_requests_not_before ON sync_requests (not_before);

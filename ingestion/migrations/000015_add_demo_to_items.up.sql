-- The item the nightly demo job adds transactions to (internal/demo), so it can
-- find it again without touching banks that visitors linked.
ALTER TABLE items ADD COLUMN demo BOOLEAN NOT NULL DEFAULT false;

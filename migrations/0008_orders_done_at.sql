ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS done_at TIMESTAMPTZ;

UPDATE orders
SET done_at = COALESCE(done_at, updated_at)
WHERE status = 'done' AND done_at IS NULL;

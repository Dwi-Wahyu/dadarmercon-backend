-- ============================================================
-- 0003_profit_mode_and_fixed_platform.sql
-- 1. Profit calculation mode ('COGS' | 'DAILY_PURCHASE') on store_config & orders snapshot
-- 2. Daily purchase logs for DAILY_PURCHASE mode
-- 3. Fixed platform fee scheme (500/qty, free if qty > 5)
-- ============================================================

ALTER TABLE store_config
    ADD COLUMN IF NOT EXISTS profit_mode TEXT NOT NULL DEFAULT 'COGS'
        CHECK (profit_mode IN ('COGS', 'DAILY_PURCHASE'));

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS profit_mode TEXT NOT NULL DEFAULT 'COGS'
        CHECK (profit_mode IN ('COGS', 'DAILY_PURCHASE'));

CREATE TABLE IF NOT EXISTS daily_purchase_logs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    purchase_date     DATE NOT NULL,
    total_cost_cents  INT NOT NULL CHECK (total_cost_cents >= 0),
    notes             TEXT NOT NULL DEFAULT '',
    stock_snapshot    JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_by        UUID REFERENCES users(id),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_daily_purchase_date ON daily_purchase_logs(purchase_date DESC, created_at DESC);

UPDATE platform_config
SET fee_per_qty_cents = 500,
    free_threshold_qty = 5;

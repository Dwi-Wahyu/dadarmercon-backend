-- ============================================================
-- 0007_customer_suspend_and_terms.sql
-- 1. Superadmin-configurable customer suspend policy & T&C text on platform_config
-- 2. Browser ID & proof rejection count tracking on orders
-- 3. browser_suspends table for cross-device customer suspend enforcement
-- ============================================================

ALTER TABLE platform_config
    ADD COLUMN IF NOT EXISTS proof_rejection_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS proof_rejection_max_count INT NOT NULL DEFAULT 3
        CHECK (proof_rejection_max_count BETWEEN 1 AND 20),
    ADD COLUMN IF NOT EXISTS proof_rejection_duration_days INT NOT NULL DEFAULT 3
        CHECK (proof_rejection_duration_days BETWEEN 1 AND 365),
    ADD COLUMN IF NOT EXISTS unpaid_cancel_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS unpaid_cancel_max_per_day INT NOT NULL DEFAULT 3
        CHECK (unpaid_cancel_max_per_day BETWEEN 1 AND 50),
    ADD COLUMN IF NOT EXISTS unpaid_cancel_duration_mode TEXT NOT NULL DEFAULT 'end_of_day'
        CHECK (unpaid_cancel_duration_mode IN ('end_of_day', 'custom_days')),
    ADD COLUMN IF NOT EXISTS unpaid_cancel_duration_days INT NOT NULL DEFAULT 1
        CHECK (unpaid_cancel_duration_days BETWEEN 1 AND 365),
    ADD COLUMN IF NOT EXISTS terms_and_conditions_text TEXT;

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS browser_id TEXT,
    ADD COLUMN IF NOT EXISTS proof_rejection_count INT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_orders_browser_id ON orders(browser_id) WHERE browser_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS browser_suspends (
    browser_id TEXT PRIMARY KEY,
    fictitious_order_count INT NOT NULL DEFAULT 0,
    unpaid_cancel_date DATE,
    unpaid_cancel_count INT NOT NULL DEFAULT 0,
    suspended_until TIMESTAMPTZ,
    suspend_category TEXT
        CHECK (suspend_category IS NULL OR suspend_category IN ('proof_rejection', 'unpaid_cancel', 'review_abuse', 'manual')),
    suspend_reason TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_browser_suspends_until ON browser_suspends(suspended_until)
    WHERE suspended_until IS NOT NULL;

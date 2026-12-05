-- ============================================================
-- 0004_busy_mode.sql
-- Add busy_mode toggle on store_config for customer busy notice
-- ============================================================

ALTER TABLE store_config
    ADD COLUMN IF NOT EXISTS busy_mode BOOLEAN NOT NULL DEFAULT FALSE;

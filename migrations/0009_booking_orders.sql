ALTER TABLE store_config
    ADD COLUMN IF NOT EXISTS booking_cancel_cutoff_hours INT NOT NULL DEFAULT 2
        CHECK (booking_cancel_cutoff_hours BETWEEN 1 AND 12);

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS is_scheduled_booking BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS scheduled_pickup_time TEXT,
    ADD COLUMN IF NOT EXISTS scheduled_pickup_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS booking_ready_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS booking_picked_up_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS cancelled_via_booking BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_orders_booking_active
    ON orders(is_scheduled_booking, status, scheduled_pickup_at)
    WHERE is_scheduled_booking = TRUE;

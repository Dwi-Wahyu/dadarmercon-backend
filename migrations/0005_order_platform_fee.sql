ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS subtotal_cents INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS platform_fee_cents INT NOT NULL DEFAULT 0;

UPDATE orders
SET subtotal_cents = total_cents
WHERE subtotal_cents = 0 AND total_cents > 0;

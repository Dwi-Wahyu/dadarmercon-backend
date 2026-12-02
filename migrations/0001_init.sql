CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TYPE order_status AS ENUM ('waiting', 'cooking', 'done', 'cancelled');
CREATE TYPE payment_status AS ENUM ('unpaid', 'claimed', 'paid', 'rejected');
CREATE TYPE pay_method AS ENUM ('qris', 'cash');
CREATE TYPE fulfillment_type AS ENUM ('delivery', 'pickup', 'takeaway');
CREATE TYPE order_source AS ENUM ('qr', 'pos');
CREATE TYPE user_role AS ENUM ('owner', 'kasir', 'superadmin');
CREATE TYPE dispute_type AS ENUM ('complain', 'refund');
CREATE TYPE dispute_status AS ENUM ('open', 'reviewing', 'resolved', 'rejected');
CREATE TYPE billing_status AS ENUM ('pending', 'paid', 'overdue');

CREATE TABLE users (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username      TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role          user_role NOT NULL DEFAULT 'kasir',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE store_config (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    store_name          TEXT NOT NULL DEFAULT 'Kantin Dadar Mercon',
    location            TEXT NOT NULL DEFAULT '',
    wa_number           TEXT NOT NULL DEFAULT '',
    qris_static         TEXT NOT NULL DEFAULT '',
    qris_nmid           TEXT NOT NULL DEFAULT '',
    qris_image_key      TEXT,
    pay_window_minutes  INT NOT NULL DEFAULT 10 CHECK (pay_window_minutes BETWEEN 1 AND 60),
    prep_minutes        INT NOT NULL DEFAULT 15 CHECK (prep_minutes BETWEEN 1 AND 120),
    receipt_footer      TEXT NOT NULL DEFAULT 'Terima kasih telah memesan di Dadar Mercon',
    sound_order         BOOLEAN NOT NULL DEFAULT TRUE,
    sound_proof         BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE business_hours (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    day_of_week  INT NOT NULL UNIQUE CHECK (day_of_week BETWEEN 0 AND 6),
    open_time    TIME,
    close_time   TIME,
    is_closed    BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE categories (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug        TEXT NOT NULL UNIQUE,
    label       TEXT NOT NULL,
    sort_order  INT NOT NULL DEFAULT 0,
    is_default  BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE menu_items (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug              TEXT NOT NULL UNIQUE,
    name              TEXT NOT NULL,
    description       TEXT NOT NULL DEFAULT '',
    detail            TEXT NOT NULL DEFAULT '',
    price_cents       INT NOT NULL CHECK (price_cents >= 0),
    category_id       UUID NOT NULL REFERENCES categories(id) ON DELETE RESTRICT,
    image_object_key  TEXT,
    image_url_cache   TEXT,
    image_position    TEXT DEFAULT '50% 50%',
    is_spicy          BOOLEAN NOT NULL DEFAULT FALSE,
    tag               TEXT,
    available         BOOLEAN NOT NULL DEFAULT TRUE,
    sort_order        INT NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE menu_ingredients (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    menu_item_id  UUID NOT NULL REFERENCES menu_items(id) ON DELETE CASCADE,
    name          TEXT NOT NULL,
    sort_order    INT NOT NULL DEFAULT 0
);

CREATE TABLE addons (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug        TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    price_cents INT NOT NULL CHECK (price_cents >= 0),
    available   BOOLEAN NOT NULL DEFAULT TRUE,
    sort_order  INT NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE menu_addon_eligibility (
    menu_item_id  UUID NOT NULL REFERENCES menu_items(id) ON DELETE CASCADE,
    addon_id      UUID NOT NULL REFERENCES addons(id) ON DELETE CASCADE,
    PRIMARY KEY (menu_item_id, addon_id)
);

CREATE TABLE product_costs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    menu_item_id    UUID NOT NULL REFERENCES menu_items(id) ON DELETE CASCADE,
    hpp_cents       INT NOT NULL CHECK (hpp_cents >= 0),
    effective_from  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_product_costs_item ON product_costs(menu_item_id, effective_from DESC);

CREATE TABLE addon_costs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    addon_id        UUID NOT NULL REFERENCES addons(id) ON DELETE CASCADE,
    hpp_cents       INT NOT NULL CHECK (hpp_cents >= 0),
    effective_from  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_addon_costs_addon ON addon_costs(addon_id, effective_from DESC);

CREATE TABLE platform_config (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fee_per_qty_cents    INT NOT NULL DEFAULT 500 CHECK (fee_per_qty_cents >= 0),
    free_threshold_qty   INT NOT NULL DEFAULT 4 CHECK (free_threshold_qty >= 1),
    billing_period       TEXT NOT NULL DEFAULT 'weekly',
    overdue_after_days   INT NOT NULL DEFAULT 7,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE weekly_billings (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    period_start         DATE NOT NULL,
    period_end           DATE NOT NULL,
    gross_fee_cents      INT NOT NULL DEFAULT 0,
    reversal_cents       INT NOT NULL DEFAULT 0,
    net_fee_cents        INT NOT NULL DEFAULT 0,
    status               billing_status NOT NULL DEFAULT 'pending',
    paid_at              TIMESTAMPTZ,
    paid_by_user_id      UUID REFERENCES users(id),
    proof_object_key     TEXT,
    proof_expires_at     TIMESTAMPTZ,
    notes                TEXT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (period_start, period_end)
);
CREATE INDEX idx_billing_status ON weekly_billings(status);
CREATE INDEX idx_billing_period ON weekly_billings(period_start DESC);

CREATE TABLE orders (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue_number         INT NOT NULL,
    ref                  TEXT NOT NULL UNIQUE,
    customer_name        TEXT NOT NULL,
    table_id             TEXT NOT NULL DEFAULT '',
    fulfillment          fulfillment_type NOT NULL,
    note                 TEXT NOT NULL DEFAULT '',
    total_cents          INT NOT NULL CHECK (total_cents >= 0),
    status               order_status NOT NULL DEFAULT 'waiting',
    payment_status       payment_status NOT NULL DEFAULT 'unpaid',
    pay_method           pay_method NOT NULL DEFAULT 'qris',
    source               order_source NOT NULL DEFAULT 'qr',
    qris_payload         TEXT,
    pay_window_minutes   INT NOT NULL DEFAULT 10,
    prep_minutes         INT NOT NULL DEFAULT 15,
    pay_by               TIMESTAMPTZ NOT NULL,
    eta_at               TIMESTAMPTZ,
    eta_adjusted         BOOLEAN NOT NULL DEFAULT FALSE,
    cash_received_cents  INT,
    cash_change_cents    INT,
    refund_amount_cents  INT NOT NULL DEFAULT 0,
    canceled             BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_reason        TEXT,
    canceled_at          TIMESTAMPTZ,
    proof_object_key     TEXT,
    proof_at             TIMESTAMPTZ,
    proof_expires_at     TIMESTAMPTZ,
    proof_reject_reason  TEXT,
    billing_id           UUID REFERENCES weekly_billings(id),
    created_by           UUID REFERENCES users(id),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_orders_status ON orders(status);
CREATE INDEX idx_orders_payment ON orders(payment_status);
CREATE INDEX idx_orders_created_at ON orders(created_at DESC);
CREATE INDEX idx_orders_ref ON orders(ref);
CREATE INDEX idx_orders_customer ON orders(customer_name);
CREATE INDEX idx_orders_billing ON orders(billing_id);

CREATE TABLE order_lines (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id     UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    variant_key  TEXT NOT NULL,
    name         TEXT NOT NULL,
    price_cents  INT NOT NULL,
    qty          INT NOT NULL CHECK (qty >= 1),
    hpp_cents    INT NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_order_lines_order ON order_lines(order_id);

CREATE TABLE order_line_addons (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_line_id     UUID NOT NULL REFERENCES order_lines(id) ON DELETE CASCADE,
    addon_name        TEXT NOT NULL,
    addon_price_cents INT NOT NULL DEFAULT 0
);
CREATE INDEX idx_order_line_addons_line ON order_line_addons(order_line_id);

CREATE TABLE billing_line_items (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    billing_id       UUID NOT NULL REFERENCES weekly_billings(id) ON DELETE CASCADE,
    order_id         UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    total_qty        INT NOT NULL,
    is_free          BOOLEAN NOT NULL,
    fee_cents        INT NOT NULL,
    is_reversed      BOOLEAN NOT NULL DEFAULT FALSE,
    reversal_cents   INT NOT NULL DEFAULT 0,
    net_fee_cents    INT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (order_id)
);
CREATE INDEX idx_billing_items_billing ON billing_line_items(billing_id);
CREATE INDEX idx_billing_items_order ON billing_line_items(order_id);

CREATE TABLE disputes (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id             UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    type                 dispute_type NOT NULL,
    status               dispute_status NOT NULL DEFAULT 'open',
    amount_cents         INT NOT NULL DEFAULT 0,
    description          TEXT NOT NULL DEFAULT '',
    proof_object_key     TEXT,
    proof_at             TIMESTAMPTZ,
    proof_expires_at     TIMESTAMPTZ,
    refund_amount_cents  INT NOT NULL DEFAULT 0,
    resolution_note      TEXT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_disputes_order ON disputes(order_id);
CREATE INDEX idx_disputes_status ON disputes(status);

CREATE TABLE reviews (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id    UUID NOT NULL UNIQUE REFERENCES orders(id) ON DELETE CASCADE,
    rating      INT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    comment     TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_reviews_rating ON reviews(rating);
CREATE INDEX idx_reviews_created ON reviews(created_at DESC);

CREATE TABLE push_subscriptions (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID REFERENCES users(id) ON DELETE CASCADE,
    order_id    UUID REFERENCES orders(id) ON DELETE CASCADE,
    endpoint    TEXT NOT NULL UNIQUE,
    p256dh      TEXT NOT NULL,
    auth        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_push_user ON push_subscriptions(user_id) WHERE user_id IS NOT NULL;
CREATE INDEX idx_push_order ON push_subscriptions(order_id) WHERE order_id IS NOT NULL;

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_store_config_updated BEFORE UPDATE ON store_config
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_menu_items_updated BEFORE UPDATE ON menu_items
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_addons_updated BEFORE UPDATE ON addons
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_orders_updated BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_disputes_updated BEFORE UPDATE ON disputes
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_weekly_billings_updated BEFORE UPDATE ON weekly_billings
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_platform_config_updated BEFORE UPDATE ON platform_config
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

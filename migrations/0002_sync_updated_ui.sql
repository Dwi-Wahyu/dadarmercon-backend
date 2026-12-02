-- ============================================================
-- 0002_sync_updated_ui.sql
-- Sync schema and seed catalog with updated-ui-refference + daily billing/trial
-- ============================================================

-- 1. Store Config: open_mode (auto/open/closed) & closed_note
ALTER TABLE store_config
    ADD COLUMN IF NOT EXISTS open_mode TEXT NOT NULL DEFAULT 'auto'
        CHECK (open_mode IN ('auto', 'open', 'closed')),
    ADD COLUMN IF NOT EXISTS closed_note TEXT NOT NULL DEFAULT '';

-- 2. Menu Items: daily stock tracking + soft-archive for legacy items
ALTER TABLE menu_items
    ADD COLUMN IF NOT EXISTS stock INT CHECK (stock IS NULL OR stock >= 0),
    ADD COLUMN IF NOT EXISTS track_daily_stock BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS sold_out_auto BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS is_archived BOOLEAN NOT NULL DEFAULT FALSE;

-- 3. Addons: daily stock, shared_stock_role (rice/egg), visuals, archive
ALTER TABLE addons
    ADD COLUMN IF NOT EXISTS stock INT CHECK (stock IS NULL OR stock >= 0),
    ADD COLUMN IF NOT EXISTS track_daily_stock BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS sold_out_auto BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS shared_stock_role TEXT
        CHECK (shared_stock_role IS NULL OR shared_stock_role IN ('rice', 'egg')),
    ADD COLUMN IF NOT EXISTS description TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS image_url TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS is_spicy BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS is_archived BOOLEAN NOT NULL DEFAULT FALSE;

-- 4. Orders: stock deduction & restoration snapshots
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS stock_deducted JSONB,
    ADD COLUMN IF NOT EXISTS stock_restored BOOLEAN NOT NULL DEFAULT FALSE;

-- 5. Disputes: 2-step payout flow ('approved' -> sent_at -> received_at / auto -> 'resolved'), multi-photo, reasons
ALTER TYPE dispute_status ADD VALUE IF NOT EXISTS 'approved';

ALTER TABLE disputes
    ADD COLUMN IF NOT EXISTS reason TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reason_label TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS photo_keys JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS reviewed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS sent_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS received_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS received_auto BOOLEAN NOT NULL DEFAULT FALSE;

-- 6. Reviews: per-menu ratings, moderation status, featured pin, owner reply
ALTER TABLE reviews
    ADD COLUMN IF NOT EXISTS menu_ratings JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'published', 'hidden')),
    ADD COLUMN IF NOT EXISTS featured BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS reply TEXT,
    ADD COLUMN IF NOT EXISTS replied_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_reviews_status ON reviews(status);

-- 7. Platform Config & Daily Billing: 500/qty, free if > 5, daily period, is_trial toggle
ALTER TABLE platform_config
    ADD COLUMN IF NOT EXISTS is_trial BOOLEAN NOT NULL DEFAULT TRUE;

UPDATE platform_config
SET free_threshold_qty = 5,
    billing_period = 'daily';

ALTER TABLE weekly_billings
    ADD COLUMN IF NOT EXISTS is_trial_waived BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS simulated_fee_cents INT NOT NULL DEFAULT 0;

-- 8. Migrate already-seeded DB catalog to updated-ui-refference (Nasi Telur + 10 Addons)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM store_config) THEN
        -- Archive legacy 12 menu items if present
        UPDATE menu_items
        SET is_archived = TRUE, available = FALSE
        WHERE id IN (
            '00000000-0000-0000-0002-000000000001',
            '00000000-0000-0000-0002-000000000002',
            '00000000-0000-0000-0002-000000000003',
            '00000000-0000-0000-0002-000000000004',
            '00000000-0000-0000-0002-000000000005',
            '00000000-0000-0000-0002-000000000006',
            '00000000-0000-0000-0002-000000000007',
            '00000000-0000-0000-0002-000000000008',
            '00000000-0000-0000-0002-000000000009',
            '00000000-0000-0000-0002-000000000010',
            '00000000-0000-0000-0002-000000000011',
            '00000000-0000-0000-0002-000000000012'
        );

        -- Insert Nastel (Nasi Telur)
        INSERT INTO menu_items (
            id, slug, name, description, detail, price_cents, category_id,
            image_url_cache, image_position, is_spicy, tag, available,
            stock, track_daily_stock, sold_out_auto, is_archived, sort_order
        ) VALUES (
            '00000000-0000-0000-0002-000000000101',
            'nastel',
            'Nasi Telur',
            'Paket nasi hemat khas Dadar Mercon, lengkapi sendiri dengan add-on pilihanmu.',
            'Menu andalan kantin dengan nasi hangat dan telur dadar, lengkapi sendiri dengan berbagai pilihan lauk dan tambahan sesuai seleramu.',
            10000,
            '00000000-0000-0000-0001-000000000001',
            '/menu/dadar-keju.webp',
            '50% 50%',
            FALSE,
            'Terlaris',
            TRUE,
            50,
            TRUE,
            FALSE,
            FALSE,
            1
        ) ON CONFLICT (slug) DO UPDATE SET
            name = EXCLUDED.name,
            description = EXCLUDED.description,
            price_cents = EXCLUDED.price_cents,
            available = TRUE,
            stock = COALESCE(menu_items.stock, 50),
            track_daily_stock = TRUE,
            is_archived = FALSE;

        INSERT INTO product_costs (menu_item_id, hpp_cents)
        SELECT '00000000-0000-0000-0002-000000000101', 5000
        WHERE NOT EXISTS (
            SELECT 1 FROM product_costs WHERE menu_item_id = '00000000-0000-0000-0002-000000000101'
        );

        -- Archive legacy addons that don't belong to new catalog
        UPDATE addons
        SET is_archived = TRUE, available = FALSE
        WHERE id IN (
            '00000000-0000-0000-0003-000000000003',
            '00000000-0000-0000-0003-000000000004',
            '00000000-0000-0000-0003-000000000005'
        );

        -- Update existing 'paru' and 'ayam' addons to updated catalog specs
        UPDATE addons SET
            name = 'Paru', price_cents = 10000, available = TRUE,
            stock = 15, track_daily_stock = TRUE, shared_stock_role = NULL,
            description = 'Potongan paru sapi goreng rempah gurih renyah.',
            image_url = '/menu/nasi-ayam.webp', is_spicy = FALSE, is_archived = FALSE, sort_order = 10
        WHERE slug = 'paru';

        INSERT INTO addon_costs (addon_id, hpp_cents)
        SELECT id, 5500 FROM addons WHERE slug = 'paru';

        UPDATE addons SET
            name = 'Ayam', price_cents = 7000, available = TRUE,
            stock = 20, track_daily_stock = TRUE, shared_stock_role = NULL,
            description = 'Tambahan porsi ayam suwir bumbu pedas mercon.',
            image_url = '/menu/nasi-ayam.webp', is_spicy = TRUE, is_archived = FALSE, sort_order = 4
        WHERE slug = 'ayam';

        INSERT INTO addon_costs (addon_id, hpp_cents)
        SELECT id, 4300 FROM addons WHERE slug = 'ayam';

        -- Upsert remaining 8 addons from updated-ui-refference
        INSERT INTO addons (id, slug, name, price_cents, available, stock, track_daily_stock, shared_stock_role, description, image_url, is_spicy, is_archived, sort_order) VALUES
            ('00000000-0000-0000-0003-000000000101', 'nasi-putih',  'Nasi Putih',  4000, TRUE, NULL, FALSE, 'rice', 'Satu porsi nasi putih hangat.',                '/menu/hero.webp',       FALSE, FALSE, 1),
            ('00000000-0000-0000-0003-000000000102', 'telur-ceplok','Telur Ceplok',4000, TRUE, NULL, FALSE, 'egg',  'Telur ceplok setengah matang atau matang.',     '/menu/hero.webp',       FALSE, FALSE, 2),
            ('00000000-0000-0000-0003-000000000103', 'telur-dadar', 'Telur Dadar', 4000, TRUE, NULL, FALSE, 'egg',  'Telur dadar goreng garing.',                    '/menu/dadar-keju.webp', FALSE, FALSE, 3),
            ('00000000-0000-0000-0003-000000000105', 'ayam-geprek', 'Ayam Geprek', 8000, TRUE, 20,   TRUE,  NULL,   'Ayam goreng krispi digeprek dengan sambal.',    '/menu/nasi-ayam.webp',  TRUE,  FALSE, 5),
            ('00000000-0000-0000-0003-000000000106', 'tongkol',     'Tongkol',     7000, TRUE, 20,   TRUE,  NULL,   'Tongkol bumbu pedas.',                          '/menu/sosis.webp',      FALSE, FALSE, 6),
            ('00000000-0000-0000-0003-000000000107', 'cumi',        'Cumi',        9000, TRUE, 15,   TRUE,  NULL,   'Cumi goreng bumbu gurih.',                      '/menu/sosis.webp',      FALSE, FALSE, 7),
            ('00000000-0000-0000-0003-000000000108', 'udang',       'Udang',       9000, TRUE, 15,   TRUE,  NULL,   'Udang goreng bumbu gurih.',                     '/menu/sosis.webp',      FALSE, FALSE, 8),
            ('00000000-0000-0000-0003-000000000109', 'beef',        'Beef',       10000, TRUE, 15,   TRUE,  NULL,   'Irisan daging sapi bumbu pedas.',               '/menu/nasi-ayam.webp',  FALSE, FALSE, 9)
        ON CONFLICT (slug) DO UPDATE SET
            name = EXCLUDED.name,
            price_cents = EXCLUDED.price_cents,
            stock = EXCLUDED.stock,
            track_daily_stock = EXCLUDED.track_daily_stock,
            shared_stock_role = EXCLUDED.shared_stock_role,
            description = EXCLUDED.description,
            image_url = EXCLUDED.image_url,
            is_spicy = EXCLUDED.is_spicy,
            is_archived = FALSE,
            sort_order = EXCLUDED.sort_order;

        -- HPP for the new 8 addons
        INSERT INTO addon_costs (addon_id, hpp_cents)
        SELECT id, CASE slug
            WHEN 'nasi-putih' THEN 2000
            WHEN 'telur-ceplok' THEN 2000
            WHEN 'telur-dadar' THEN 2000
            WHEN 'ayam-geprek' THEN 4000
            WHEN 'tongkol' THEN 3500
            WHEN 'cumi' THEN 4500
            WHEN 'udang' THEN 4500
            WHEN 'beef' THEN 5000
            ELSE 2000
        END
        FROM addons
        WHERE slug IN ('nasi-putih','telur-ceplok','telur-dadar','ayam-geprek','tongkol','cumi','udang','beef')
          AND NOT EXISTS (SELECT 1 FROM addon_costs ac WHERE ac.addon_id = addons.id);

        -- Link eligibility for nastel with all active non-archived addons
        INSERT INTO menu_addon_eligibility (menu_item_id, addon_id)
        SELECT '00000000-0000-0000-0002-000000000101', a.id
        FROM addons a
        WHERE a.is_archived = FALSE
        ON CONFLICT DO NOTHING;
    END IF;
END $$;

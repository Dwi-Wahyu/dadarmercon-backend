use sqlx::PgPool;
use uuid::Uuid;

const SEED_CONFIG_ID: Uuid = Uuid::from_u128(0x00000000_0000_0000_0000_000000000010);
const SEED_PLATFORM_CONFIG_ID: Uuid = Uuid::from_u128(0x00000000_0000_0000_0000_000000000020);

const SEED_OWNER_ID: Uuid = Uuid::from_u128(0x00000000_0000_0000_0000_000000000001);
const SEED_KASIR_ID: Uuid = Uuid::from_u128(0x00000000_0000_0000_0000_000000000002);
const SEED_SUPERADMIN_ID: Uuid = Uuid::from_u128(0x00000000_0000_0000_0000_000000000099);

/// Idempotent ACID seed executed inside a single transaction on API startup.
pub async fn run_seed_if_needed(pool: &PgPool) -> Result<(), sqlx::Error> {
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM store_config WHERE id = $1)")
            .bind(SEED_CONFIG_ID)
            .fetch_one(pool)
            .await?;

    if exists {
        tracing::info!("Seed skipped — initial data already exists");
        return Ok(());
    }

    tracing::info!("Running ACID seed transaction (v2.0)...");
    let mut tx = pool.begin().await?;

    let owner_hash = bcrypt::hash("owner123", 10).expect("bcrypt hash");
    let kasir_hash = bcrypt::hash("kasir123", 10).expect("bcrypt hash");
    let super_hash = bcrypt::hash("superadmin123", 10).expect("bcrypt hash");

    // 1. Users
    sqlx::query(
        r#"
        INSERT INTO users (id, username, password_hash, role) VALUES
          ($1, 'owner', $2, 'owner'),
          ($3, 'kasir', $4, 'kasir'),
          ($5, 'superadmin', $6, 'superadmin')
        ON CONFLICT (username) DO NOTHING
        "#,
    )
    .bind(SEED_OWNER_ID)
    .bind(owner_hash)
    .bind(SEED_KASIR_ID)
    .bind(kasir_hash)
    .bind(SEED_SUPERADMIN_ID)
    .bind(super_hash)
    .execute(&mut *tx)
    .await?;

    // 2. Store config (static QRIS image uploaded via Settings; open_mode = auto)
    sqlx::query(
        r#"
        INSERT INTO store_config (
          id, store_name, location, wa_number, qris_static, qris_nmid,
          open_mode, closed_note, pay_window_minutes, prep_minutes, receipt_footer,
          sound_order, sound_proof
        ) VALUES (
          $1, 'Kantin Dadar Mercon',
          'Kantin Pusat, lantai dasar Gedung Student Center',
          '6281234567890',
          '',
          'ID1025 3348 1190',
          'auto', '',
          10, 15,
          'Terima kasih telah memesan di Dadar Mercon',
          TRUE, TRUE
        ) ON CONFLICT (id) DO NOTHING
        "#,
    )
    .bind(SEED_CONFIG_ID)
    .execute(&mut *tx)
    .await?;

    // 3. Platform config (daily billing, 500/qty, free > 5, trial enabled by default)
    sqlx::query(
        r#"
        INSERT INTO platform_config (
          id, fee_per_qty_cents, free_threshold_qty, billing_period, overdue_after_days, is_trial
        ) VALUES ($1, 500, 5, 'daily', 7, TRUE)
        ON CONFLICT (id) DO NOTHING
        "#,
    )
    .bind(SEED_PLATFORM_CONFIG_ID)
    .execute(&mut *tx)
    .await?;

    // 4. Business hours
    sqlx::query(
        r#"
        INSERT INTO business_hours (day_of_week, open_time, close_time, is_closed) VALUES
          (0, NULL, NULL, TRUE),
          (1, '07:00', '17:00', FALSE),
          (2, '07:00', '17:00', FALSE),
          (3, '07:00', '17:00', FALSE),
          (4, '07:00', '17:00', FALSE),
          (5, '07:00', '17:00', FALSE),
          (6, '08:00', '14:00', FALSE)
        ON CONFLICT (day_of_week) DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await?;

    // 5. Categories
    sqlx::query(
        r#"
        INSERT INTO categories (id, slug, label, sort_order, is_default) VALUES
          ('00000000-0000-0000-0001-000000000001', 'paket',   'Paket Nasi',    1, TRUE),
          ('00000000-0000-0000-0001-000000000002', 'dadar',   'Dadar Spesial', 2, TRUE),
          ('00000000-0000-0000-0001-000000000003', 'lauk',    'Lauk Tambahan', 3, TRUE),
          ('00000000-0000-0000-0001-000000000004', 'minuman', 'Minuman',       4, TRUE)
        ON CONFLICT (slug) DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await?;

    // 6. Active Menu: Nasi Telur (nastel)
    sqlx::query(
        r#"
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
        ) ON CONFLICT (slug) DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO menu_ingredients (menu_item_id, name, sort_order) VALUES
          ('00000000-0000-0000-0002-000000000101', 'Nasi putih hangat', 1),
          ('00000000-0000-0000-0002-000000000101', 'Telur dadar/ceplok', 2),
          ('00000000-0000-0000-0002-000000000101', 'Sambal bawang mercon', 3)
        "#,
    )
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT INTO product_costs (menu_item_id, hpp_cents) VALUES ('00000000-0000-0000-0002-000000000101', 5000)",
    )
    .execute(&mut *tx)
    .await?;

    // 7. Addons (3 shared-stock on Nastel + 7 independent daily-stock lauk)
    sqlx::query(
        r#"
        INSERT INTO addons (id, slug, name, price_cents, available, stock, track_daily_stock, shared_stock_role, description, image_url, is_spicy, is_archived, sort_order) VALUES
          ('00000000-0000-0000-0003-000000000101', 'nasi-putih',  'Nasi Putih',   4000, TRUE, NULL, FALSE, 'rice', 'Satu porsi nasi putih hangat.',                '/menu/hero.webp',       FALSE, FALSE, 1),
          ('00000000-0000-0000-0003-000000000102', 'telur-ceplok','Telur Ceplok', 4000, TRUE, NULL, FALSE, 'egg',  'Telur ceplok setengah matang atau matang.',     '/menu/hero.webp',       FALSE, FALSE, 2),
          ('00000000-0000-0000-0003-000000000103', 'telur-dadar', 'Telur Dadar',  4000, TRUE, NULL, FALSE, 'egg',  'Telur dadar goreng garing.',                    '/menu/dadar-keju.webp', FALSE, FALSE, 3),
          ('00000000-0000-0000-0003-000000000002', 'ayam',        'Ayam',         7000, TRUE, 20,   TRUE,  NULL,   'Tambahan porsi ayam suwir bumbu pedas mercon.', '/menu/nasi-ayam.webp',  TRUE,  FALSE, 4),
          ('00000000-0000-0000-0003-000000000105', 'ayam-geprek', 'Ayam Geprek',  8000, TRUE, 20,   TRUE,  NULL,   'Ayam goreng krispi digeprek dengan sambal.',    '/menu/nasi-ayam.webp',  TRUE,  FALSE, 5),
          ('00000000-0000-0000-0003-000000000106', 'tongkol',     'Tongkol',      7000, TRUE, 20,   TRUE,  NULL,   'Tongkol bumbu pedas.',                          '/menu/sosis.webp',      FALSE, FALSE, 6),
          ('00000000-0000-0000-0003-000000000107', 'cumi',        'Cumi',         9000, TRUE, 15,   TRUE,  NULL,   'Cumi goreng bumbu gurih.',                      '/menu/sosis.webp',      FALSE, FALSE, 7),
          ('00000000-0000-0000-0003-000000000108', 'udang',       'Udang',        9000, TRUE, 15,   TRUE,  NULL,   'Udang goreng bumbu gurih.',                     '/menu/sosis.webp',      FALSE, FALSE, 8),
          ('00000000-0000-0000-0003-000000000109', 'beef',        'Beef',        10000, TRUE, 15,   TRUE,  NULL,   'Irisan daging sapi bumbu pedas.',               '/menu/nasi-ayam.webp',  FALSE, FALSE, 9),
          ('00000000-0000-0000-0003-000000000001', 'paru',        'Paru',        10000, TRUE, 15,   TRUE,  NULL,   'Potongan paru sapi goreng rempah gurih renyah.','/menu/nasi-ayam.webp',  FALSE, FALSE, 10)
        ON CONFLICT (slug) DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO addon_costs (addon_id, hpp_cents) VALUES
          ('00000000-0000-0000-0003-000000000101', 2000),
          ('00000000-0000-0000-0003-000000000102', 2000),
          ('00000000-0000-0000-0003-000000000103', 2000),
          ('00000000-0000-0000-0003-000000000002', 4300),
          ('00000000-0000-0000-0003-000000000105', 4000),
          ('00000000-0000-0000-0003-000000000106', 3500),
          ('00000000-0000-0000-0003-000000000107', 4500),
          ('00000000-0000-0000-0003-000000000108', 4500),
          ('00000000-0000-0000-0003-000000000109', 5000),
          ('00000000-0000-0000-0003-000000000001', 5500)
        "#,
    )
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO menu_addon_eligibility (menu_item_id, addon_id)
        SELECT '00000000-0000-0000-0002-000000000101', a.id
        FROM addons a
        WHERE a.is_archived = FALSE
        ON CONFLICT DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    tracing::info!("ACID seed v2.0 completed successfully");
    Ok(())
}

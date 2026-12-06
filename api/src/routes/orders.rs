use crate::error::AppError;
use crate::services::cron::reverse_order_commission_tx;
use crate::services::push::PushService;
use crate::services::r2::{R2Service, UploadContext};
use crate::services::redis_ws::RealtimeHub;
use crate::services::suspend::{
    extract_browser_id, format_until_id, get_browser_suspend, record_unpaid_cancel_tx,
};
use actix_web::{get, post, web, HttpRequest, HttpResponse};
use chrono::{DateTime, Datelike, Duration, NaiveTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{BTreeSet, HashMap};
use uuid::Uuid;

pub const PLATFORM_FEE_PER_QTY_CENTS: i32 = 500;
pub const PLATFORM_FREE_THRESHOLD_QTY: i32 = 5;

/// Platform fee is borne by the customer on QR self-orders (unless trial or total_qty > 5).
/// Cashier POS orders (`source != "qr"`) are exempt from platform commission.
pub fn calculate_platform_fee_cents(source: &str, total_qty: i32, is_trial: bool) -> i32 {
    if source != "qr" || is_trial || total_qty <= 0 || total_qty > PLATFORM_FREE_THRESHOLD_QTY {
        return 0;
    }
    total_qty * PLATFORM_FEE_PER_QTY_CENTS
}

/// Computes owner's net food revenue on an order so customer-paid platform fees never inflate or reduce owner earnings.
pub fn owner_net_revenue_cents(total_cents: i32, platform_fee_cents: i32, refund_amount_cents: i32) -> i32 {
    if refund_amount_cents > 0 {
        total_cents - refund_amount_cents
    } else {
        total_cents - platform_fee_cents
    }
}

#[derive(Deserialize)]
pub struct OrderLineInput {
    pub menu_item_id: Uuid,
    #[serde(default)]
    pub addon_ids: Vec<Uuid>,
    pub qty: i32,
}

#[derive(Clone, Debug, Default)]
pub struct BookingInput {
    pub is_scheduled_booking: bool,
    pub scheduled_pickup_time: Option<String>,
    pub scheduled_pickup_at: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
pub struct CreateOrderReq {
    pub customer_name: String,
    #[serde(default)]
    pub table_id: String,
    pub fulfillment: String, // "delivery" | "pickup" | "takeaway"
    #[serde(default)]
    pub note: String,
    pub lines: Vec<OrderLineInput>,
    #[serde(default)]
    pub browser_id: Option<String>,
    #[serde(default)]
    pub is_scheduled_booking: bool,
    #[serde(default)]
    pub scheduled_pickup_time: Option<String>,
    #[serde(default)]
    pub scheduled_pickup_at: Option<i64>,
}

#[derive(Serialize)]
pub struct OrderAddonDto {
    pub name: String,
    pub price_cents: i32,
}

#[derive(Serialize)]
pub struct OrderLineDto {
    pub id: Uuid,
    pub variant_key: String,
    pub name: String,
    pub price_cents: i32,
    pub qty: i32,
    pub addons: Vec<OrderAddonDto>,
}

#[derive(Serialize)]
pub struct OrderDisputeDto {
    pub id: Uuid,
    pub order_id: Uuid,
    #[serde(rename = "type")]
    pub kind: String,
    pub status: String,
    pub amount_cents: i32,
    pub reason: String,
    pub reason_label: String,
    pub description: String,
    pub photo_urls: Vec<String>,
    pub refund_amount_cents: i32,
    pub resolution_note: Option<String>,
    pub reviewed_at: Option<i64>,
    pub resolved_at: Option<i64>,
    pub sent_at: Option<i64>,
    pub received_at: Option<i64>,
    pub received_auto: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct MenuRatingInput {
    pub menu_id: String,
    pub name: String,
    pub rating: i32,
}

#[derive(Serialize)]
pub struct OrderReviewDto {
    pub id: Uuid,
    pub rating: i32,
    pub comment: String,
    pub menu_ratings: serde_json::Value,
    pub status: String,
    pub featured: bool,
    pub reply: Option<String>,
    pub replied_at: Option<i64>,
    pub created_at: i64,
}

#[derive(Serialize)]
pub struct OrderDto {
    pub id: Uuid,
    pub queue_number: i32,
    #[serde(rename = "ref")]
    pub ref_code: String,
    pub customer_name: String,
    pub table_id: String,
    pub fulfillment: String,
    pub note: String,
    pub subtotal_cents: i32,
    pub platform_fee_cents: i32,
    pub total_cents: i32,
    pub status: String,
    pub payment_status: String,
    pub pay_method: String,
    pub source: String,
    pub profit_mode: String,
    pub qris_payload: Option<String>,
    pub pay_by: i64,
    pub eta_at: Option<i64>,
    pub done_at: Option<i64>,
    pub proof_at: Option<i64>,
    pub proof_url: Option<String>,
    pub proof_reject_reason: Option<String>,
    pub proof_rejection_count: i32,
    pub customer_rejection_count: i32,
    pub cancel_reason: Option<String>,
    pub cash_received_cents: Option<i32>,
    pub cash_change_cents: Option<i32>,
    pub refund_amount_cents: i32,
    pub stock_restored: bool,
    pub is_scheduled_booking: bool,
    pub scheduled_pickup_time: Option<String>,
    pub scheduled_pickup_at: Option<i64>,
    pub booking_ready_at: Option<i64>,
    pub booking_picked_up_at: Option<i64>,
    pub cancelled_via_booking: bool,
    pub lines: Vec<OrderLineDto>,
    pub disputes: Vec<OrderDisputeDto>,
    pub review: Option<OrderReviewDto>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Serialize, Deserialize, Default)]
pub struct StockUsageSnapshot {
    pub menu: HashMap<Uuid, i32>,
    pub addon: HashMap<Uuid, i32>,
}

async fn resolve_photo_urls(
    r2: Option<&R2Service>,
    single_key: Option<&str>,
    photo_keys: &serde_json::Value,
) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    if let Some(arr) = photo_keys.as_array() {
        for v in arr {
            if let Some(s) = v.as_str() {
                if !s.is_empty() {
                    keys.push(s.to_string());
                }
            }
        }
    }
    if keys.is_empty() {
        if let Some(k) = single_key {
            if !k.is_empty() {
                keys.push(k.to_string());
            }
        }
    }
    let Some(r2_svc) = r2 else {
        return Vec::new();
    };
    let mut urls = Vec::with_capacity(keys.len());
    for k in keys {
        if let Ok(u) = r2_svc.presign_get(&k).await {
            urls.push(u);
        }
    }
    urls
}

/// Batch-loads full OrderDto records in up to 5 queries (orders, lines, addons, disputes, reviews)
/// preserving the input `order_ids` order to avoid N+1 query cascades on admin order listings.
pub async fn build_order_dtos_batch(
    pool: &PgPool,
    r2: Option<&R2Service>,
    order_ids: &[Uuid],
) -> Result<Vec<OrderDto>, AppError> {
    if order_ids.is_empty() {
        return Ok(Vec::new());
    }

    #[derive(sqlx::FromRow)]
    struct OrderRow {
        id: Uuid,
        queue_number: i32,
        ref_code: String,
        customer_name: String,
        table_id: String,
        fulfillment: String,
        note: String,
        subtotal_cents: i32,
        platform_fee_cents: i32,
        total_cents: i32,
        status: String,
        payment_status: String,
        pay_method: String,
        source: String,
        profit_mode: String,
        qris_payload: Option<String>,
        pay_by: chrono::DateTime<Utc>,
        eta_at: Option<chrono::DateTime<Utc>>,
        done_at: Option<chrono::DateTime<Utc>>,
        proof_at: Option<chrono::DateTime<Utc>>,
        proof_object_key: Option<String>,
        proof_reject_reason: Option<String>,
        proof_rejection_count: i32,
        customer_rejection_count: i32,
        cancel_reason: Option<String>,
        cash_received_cents: Option<i32>,
        cash_change_cents: Option<i32>,
        refund_amount_cents: i32,
        stock_restored: bool,
        is_scheduled_booking: bool,
        scheduled_pickup_time: Option<String>,
        scheduled_pickup_at: Option<chrono::DateTime<Utc>>,
        booking_ready_at: Option<chrono::DateTime<Utc>>,
        booking_picked_up_at: Option<chrono::DateTime<Utc>>,
        cancelled_via_booking: bool,
        created_at: chrono::DateTime<Utc>,
        updated_at: chrono::DateTime<Utc>,
    }

    let order_rows = sqlx::query_as::<_, OrderRow>(
        r#"
        SELECT o.id, o.queue_number, o.ref AS ref_code, o.customer_name, o.table_id, o.fulfillment::text AS fulfillment, o.note,
               o.subtotal_cents, o.platform_fee_cents, o.total_cents,
               o.status::text AS status, o.payment_status::text AS payment_status, o.pay_method::text AS pay_method, o.source::text AS source, o.profit_mode, o.qris_payload,
               o.pay_by, o.eta_at, o.done_at, o.proof_at, o.proof_object_key, o.proof_reject_reason,
               o.proof_rejection_count,
               COALESCE(bs.fictitious_order_count, 0)::int AS customer_rejection_count,
               o.cancel_reason, o.cash_received_cents, o.cash_change_cents,
               o.refund_amount_cents, o.stock_restored,
               o.is_scheduled_booking, o.scheduled_pickup_time, o.scheduled_pickup_at,
               o.booking_ready_at, o.booking_picked_up_at, o.cancelled_via_booking,
               o.created_at, o.updated_at
        FROM orders o
        LEFT JOIN browser_suspends bs ON bs.browser_id = o.browser_id
        WHERE o.id = ANY($1)
        "#,
    )
    .bind(order_ids)
    .fetch_all(pool)
    .await?;

    let mut row_map: HashMap<Uuid, OrderRow> = order_rows.into_iter().map(|r| (r.id, r)).collect();
    if row_map.is_empty() {
        return Ok(Vec::new());
    }

    let line_rows = sqlx::query_as::<_, (Uuid, Uuid, String, String, i32, i32)>(
        "SELECT id, order_id, variant_key, name, price_cents, qty
         FROM order_lines WHERE order_id = ANY($1) ORDER BY created_at",
    )
    .bind(order_ids)
    .fetch_all(pool)
    .await?;

    let line_ids: Vec<Uuid> = line_rows.iter().map(|l| l.0).collect();
    let mut addons_by_line: HashMap<Uuid, Vec<OrderAddonDto>> = HashMap::new();
    if !line_ids.is_empty() {
        let addon_rows = sqlx::query_as::<_, (Uuid, String, i32)>(
            "SELECT order_line_id, addon_name, addon_price_cents
             FROM order_line_addons WHERE order_line_id = ANY($1)",
        )
        .bind(&line_ids)
        .fetch_all(pool)
        .await?;
        for (lid, name, price_cents) in addon_rows {
            addons_by_line
                .entry(lid)
                .or_default()
                .push(OrderAddonDto { name, price_cents });
        }
    }

    let mut lines_by_order: HashMap<Uuid, Vec<OrderLineDto>> = HashMap::new();
    for (lid, oid, vkey, name, price, qty) in line_rows {
        lines_by_order.entry(oid).or_default().push(OrderLineDto {
            id: lid,
            variant_key: vkey,
            name,
            price_cents: price,
            qty,
            addons: addons_by_line.remove(&lid).unwrap_or_default(),
        });
    }

    #[derive(sqlx::FromRow)]
    struct DisputeRow {
        id: Uuid,
        order_id: Uuid,
        kind: String,
        status: String,
        amount_cents: i32,
        reason: String,
        reason_label: String,
        description: String,
        proof_object_key: Option<String>,
        photo_keys: serde_json::Value,
        refund_amount_cents: i32,
        resolution_note: Option<String>,
        reviewed_at: Option<chrono::DateTime<Utc>>,
        resolved_at: Option<chrono::DateTime<Utc>>,
        sent_at: Option<chrono::DateTime<Utc>>,
        received_at: Option<chrono::DateTime<Utc>>,
        received_auto: bool,
        created_at: chrono::DateTime<Utc>,
        updated_at: chrono::DateTime<Utc>,
    }

    let d_rows = sqlx::query_as::<_, DisputeRow>(
        r#"
        SELECT id, order_id, type::text AS kind, status::text AS status, amount_cents,
               reason, reason_label, description, proof_object_key, photo_keys,
               refund_amount_cents, resolution_note, reviewed_at, resolved_at,
               sent_at, received_at, received_auto, created_at, updated_at
        FROM disputes
        WHERE order_id = ANY($1)
        ORDER BY created_at DESC
        "#,
    )
    .bind(order_ids)
    .fetch_all(pool)
    .await?;

    let mut disputes_by_order: HashMap<Uuid, Vec<OrderDisputeDto>> = HashMap::new();
    for d in d_rows {
        let photo_urls = resolve_photo_urls(r2, d.proof_object_key.as_deref(), &d.photo_keys).await;
        disputes_by_order
            .entry(d.order_id)
            .or_default()
            .push(OrderDisputeDto {
                id: d.id,
                order_id: d.order_id,
                kind: d.kind,
                status: d.status,
                amount_cents: d.amount_cents,
                reason: d.reason,
                reason_label: d.reason_label,
                description: d.description,
                photo_urls,
                refund_amount_cents: d.refund_amount_cents,
                resolution_note: d.resolution_note,
                reviewed_at: d.reviewed_at.map(|t| t.timestamp_millis()),
                resolved_at: d.resolved_at.map(|t| t.timestamp_millis()),
                sent_at: d.sent_at.map(|t| t.timestamp_millis()),
                received_at: d.received_at.map(|t| t.timestamp_millis()),
                received_auto: d.received_auto,
                created_at: d.created_at.timestamp_millis(),
                updated_at: d.updated_at.timestamp_millis(),
            });
    }

    type RevRow = (
        Uuid,
        Uuid,
        i32,
        String,
        serde_json::Value,
        String,
        bool,
        Option<String>,
        Option<chrono::DateTime<Utc>>,
        chrono::DateTime<Utc>,
    );
    let rev_rows = sqlx::query_as::<_, RevRow>(
        "SELECT order_id, id, rating, comment, menu_ratings, status, featured, reply, replied_at, created_at
         FROM reviews WHERE order_id = ANY($1)",
    )
    .bind(order_ids)
    .fetch_all(pool)
    .await?;

    let mut reviews_by_order: HashMap<Uuid, OrderReviewDto> = HashMap::with_capacity(rev_rows.len());
    for r in rev_rows {
        reviews_by_order.insert(
            r.0,
            OrderReviewDto {
                id: r.1,
                rating: r.2,
                comment: r.3,
                menu_ratings: r.4,
                status: r.5,
                featured: r.6,
                reply: r.7,
                replied_at: r.8.map(|t| t.timestamp_millis()),
                created_at: r.9.timestamp_millis(),
            },
        );
    }

    let mut out = Vec::with_capacity(order_ids.len());
    for oid in order_ids {
        let Some(row) = row_map.remove(oid) else {
            continue;
        };
        let proof_url = match (r2, row.proof_object_key.as_deref()) {
            (Some(r2_svc), Some(key)) => r2_svc.presign_get(key).await.ok(),
            _ => None,
        };
        let subtotal_cents = if row.subtotal_cents == 0 && row.total_cents > row.platform_fee_cents {
            row.total_cents - row.platform_fee_cents
        } else {
            row.subtotal_cents
        };
        out.push(OrderDto {
            id: row.id,
            queue_number: row.queue_number,
            ref_code: row.ref_code,
            customer_name: row.customer_name,
            table_id: row.table_id,
            fulfillment: row.fulfillment,
            note: row.note,
            subtotal_cents,
            platform_fee_cents: row.platform_fee_cents,
            total_cents: row.total_cents,
            status: row.status,
            payment_status: row.payment_status,
            pay_method: row.pay_method,
            source: row.source,
            profit_mode: row.profit_mode,
            qris_payload: row.qris_payload,
            pay_by: row.pay_by.timestamp_millis(),
            eta_at: row.eta_at.map(|d| d.timestamp_millis()),
            done_at: row.done_at.map(|d| d.timestamp_millis()),
            proof_at: row.proof_at.map(|d| d.timestamp_millis()),
            proof_url,
            proof_reject_reason: row.proof_reject_reason,
            proof_rejection_count: row.proof_rejection_count,
            customer_rejection_count: row.customer_rejection_count,
            cancel_reason: row.cancel_reason,
            cash_received_cents: row.cash_received_cents,
            cash_change_cents: row.cash_change_cents,
            refund_amount_cents: row.refund_amount_cents,
            stock_restored: row.stock_restored,
            is_scheduled_booking: row.is_scheduled_booking,
            scheduled_pickup_time: row.scheduled_pickup_time,
            scheduled_pickup_at: row.scheduled_pickup_at.map(|d| d.timestamp_millis()),
            booking_ready_at: row.booking_ready_at.map(|d| d.timestamp_millis()),
            booking_picked_up_at: row.booking_picked_up_at.map(|d| d.timestamp_millis()),
            cancelled_via_booking: row.cancelled_via_booking,
            lines: lines_by_order.remove(&row.id).unwrap_or_default(),
            disputes: disputes_by_order.remove(&row.id).unwrap_or_default(),
            review: reviews_by_order.remove(&row.id),
            created_at: row.created_at.timestamp_millis(),
            updated_at: row.updated_at.timestamp_millis(),
        });
    }

    Ok(out)
}

pub async fn build_order_dto(
    pool: &PgPool,
    r2: Option<&R2Service>,
    order_id: Uuid,
) -> Result<OrderDto, AppError> {
    build_order_dtos_batch(pool, r2, &[order_id])
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| AppError::NotFound("Pesanan tidak ditemukan".into()))
}

/// Restores previously deducted stock for a cancelled/expired/refunded order (idempotent via stock_restored flag).
pub async fn restore_order_stock_tx(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
) -> Result<bool, AppError> {
    let row = sqlx::query_as::<_, (Option<serde_json::Value>, bool)>(
        "SELECT stock_deducted, stock_restored FROM orders WHERE id = $1 FOR UPDATE",
    )
    .bind(order_id)
    .fetch_optional(&mut **tx)
    .await?;

    let Some((Some(deducted_val), false)) = row else {
        return Ok(false);
    };

    let Ok(snapshot) = serde_json::from_value::<StockUsageSnapshot>(deducted_val) else {
        return Ok(false);
    };

    if snapshot.menu.is_empty() && snapshot.addon.is_empty() {
        sqlx::query("UPDATE orders SET stock_restored = TRUE WHERE id = $1")
            .bind(order_id)
            .execute(&mut **tx)
            .await?;
        return Ok(false);
    }

    let mut menu_ids: Vec<Uuid> = snapshot.menu.keys().copied().collect();
    menu_ids.sort();
    for mid in menu_ids {
        let qty = snapshot.menu[&mid];
        if qty <= 0 {
            continue;
        }
        sqlx::query(
            "UPDATE menu_items
             SET stock = CASE WHEN stock IS NOT NULL THEN stock + $2 ELSE stock END,
                 available = CASE
                     WHEN stock IS NOT NULL AND sold_out_auto AND (stock + $2) > 0 THEN TRUE
                     ELSE available
                 END,
                 sold_out_auto = CASE
                     WHEN stock IS NOT NULL AND sold_out_auto AND (stock + $2) > 0 THEN FALSE
                     ELSE sold_out_auto
                 END
             WHERE id = $1",
        )
        .bind(mid)
        .bind(qty)
        .execute(&mut **tx)
        .await?;
    }

    let mut addon_ids: Vec<Uuid> = snapshot.addon.keys().copied().collect();
    addon_ids.sort();
    for aid in addon_ids {
        let qty = snapshot.addon[&aid];
        if qty <= 0 {
            continue;
        }
        sqlx::query(
            "UPDATE addons
             SET stock = CASE WHEN stock IS NOT NULL THEN stock + $2 ELSE stock END,
                 available = CASE
                     WHEN stock IS NOT NULL AND sold_out_auto AND (stock + $2) > 0 THEN TRUE
                     ELSE available
                 END,
                 sold_out_auto = CASE
                     WHEN stock IS NOT NULL AND sold_out_auto AND (stock + $2) > 0 THEN FALSE
                     ELSE sold_out_auto
                 END
             WHERE id = $1",
        )
        .bind(aid)
        .bind(qty)
        .execute(&mut **tx)
        .await?;
    }

    sqlx::query("UPDATE orders SET stock_restored = TRUE WHERE id = $1")
        .bind(order_id)
        .execute(&mut **tx)
        .await?;

    Ok(true)
}

pub async fn is_store_open_tx(tx: &mut Transaction<'_, Postgres>, open_mode: &str) -> Result<bool, AppError> {
    is_store_open_exec(&mut **tx, open_mode).await
}

async fn is_store_open_exec<'e, E>(exec: E, open_mode: &str) -> Result<bool, AppError>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    match open_mode {
        "open" => Ok(true),
        "closed" => Ok(false),
        _ => {
            let now_wib = Utc::now() + Duration::hours(7);
            let dow = now_wib.weekday().num_days_from_sunday() as i32;
            let row = sqlx::query_as::<_, (bool, Option<NaiveTime>, Option<NaiveTime>)>(
                "SELECT is_closed, open_time, close_time FROM business_hours WHERE day_of_week = $1",
            )
            .bind(dow)
            .fetch_optional(exec)
            .await?;

            let Some((is_closed, Some(open_t), Some(close_t))) = row else {
                return Ok(false);
            };
            if is_closed {
                return Ok(false);
            }
            let cur = now_wib.time();
            Ok(cur >= open_t && cur < close_t)
        }
    }
}

async fn generate_short_ref_tx(tx: &mut Transaction<'_, Postgres>) -> Result<String, AppError> {
    let date_part = (Utc::now() + Duration::hours(7))
        .format("%d%m%y")
        .to_string();
    for _ in 0..50 {
        let rand_val = (Uuid::new_v4().as_u128() % 9000) as u32 + 1000;
        let code = format!("DM-{date_part}-{rand_val}");
        let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM orders WHERE ref = $1)")
            .bind(&code)
            .fetch_one(&mut **tx)
            .await?;
        if !exists {
            return Ok(code);
        }
    }
    let tail = Utc::now().timestamp_millis().rem_euclid(1_000_000);
    Ok(format!("DM-{date_part}-{tail:06}"))
}

async fn validate_booking_slot(
    pool: &PgPool,
    open_mode: &str,
    fulfillment: &str,
    booking: &BookingInput,
) -> Result<Option<(String, DateTime<Utc>)>, AppError> {
    if !booking.is_scheduled_booking {
        return Ok(None);
    }
    if fulfillment != "pickup" {
        return Err(AppError::BadRequest(
            "Booking Ambil Nanti hanya berlaku untuk metode Pick Up".into(),
        ));
    }
    let pickup_at = booking.scheduled_pickup_at.ok_or_else(|| {
        AppError::BadRequest("Waktu pengambilan booking wajib dipilih".into())
    })?;
    let now = Utc::now();
    if pickup_at <= now + Duration::minutes(5) {
        return Err(AppError::Unprocessable(
            "Jam pengambilan booking sudah terlewat atau terlalu dekat".into(),
            "BOOKING_TIME_INVALID",
        ));
    }
    if pickup_at > now + Duration::days(8) {
        return Err(AppError::Unprocessable(
            "Booking hanya dapat dilakukan maksimal 7 hari ke depan".into(),
            "BOOKING_TIME_INVALID",
        ));
    }

    let pickup_wib = pickup_at + Duration::hours(7);
    let now_wib = now + Duration::hours(7);
    let pickup_t = pickup_wib.time();
    let dow = pickup_wib.weekday().num_days_from_sunday() as i32;

    if let Some(ref raw_time) = booking.scheduled_pickup_time {
        let trimmed = raw_time.trim();
        if !trimmed.is_empty() && NaiveTime::parse_from_str(trimmed, "%H:%M").is_err() {
            return Err(AppError::BadRequest(
                "Format jam booking tidak valid (HH:MM)".into(),
            ));
        }
    }

    let row = sqlx::query_as::<_, (bool, Option<NaiveTime>, Option<NaiveTime>)>(
        "SELECT is_closed, open_time, close_time FROM business_hours WHERE day_of_week = $1",
    )
    .bind(dow)
    .fetch_optional(pool)
    .await?;

    let is_today_override_open =
        open_mode == "open" && pickup_wib.date_naive() == now_wib.date_naive();
    if !is_today_override_open {
        let Some((is_closed, Some(open_t), Some(close_t))) = row else {
            return Err(AppError::Unprocessable(
                "Jadwal operasional untuk hari booking tidak tersedia".into(),
                "BOOKING_DAY_CLOSED",
            ));
        };
        if is_closed {
            return Err(AppError::Unprocessable(
                "Kedai tutup pada hari yang dipilih".into(),
                "BOOKING_DAY_CLOSED",
            ));
        }
        if pickup_t < open_t || pickup_t > close_t {
            return Err(AppError::Unprocessable(
                "Jam pengambilan harus berada di dalam jam operasional kedai".into(),
                "BOOKING_TIME_INVALID",
            ));
        }
    }

    let formatted_time = pickup_wib.format("%H:%M").to_string();
    Ok(Some((formatted_time, pickup_at)))
}

pub async fn insert_order_tx(
    pool: &PgPool,
    customer_name: &str,
    table_id: &str,
    fulfillment: &str,
    note: &str,
    lines_in: &[OrderLineInput],
    pay_method: &str,
    source: &str,
    cash_received_cents: Option<i32>,
    created_by: Option<Uuid>,
    browser_id: Option<&str>,
    booking: Option<&BookingInput>,
) -> Result<(Uuid, i32, String, i32, Option<String>, i64, bool), AppError> {
    if customer_name.trim().is_empty() {
        return Err(AppError::BadRequest("Nama pemesan wajib diisi".into()));
    }
    if lines_in.is_empty() {
        return Err(AppError::BadRequest("Pesanan minimal memiliki 1 item".into()));
    }
    if !matches!(fulfillment, "delivery" | "pickup" | "takeaway") {
        return Err(AppError::BadRequest("Tipe fulfillment tidak valid".into()));
    }
    if fulfillment == "delivery" && table_id.trim().is_empty() {
        return Err(AppError::BadRequest("Nomor meja wajib dipilih untuk antar ke meja".into()));
    }

    if source == "qr" {
        if let Some(bid) = browser_id {
            if let Some(susp) = get_browser_suspend(pool, bid).await? {
                if susp.is_suspended {
                    let reason = susp
                        .suspend_reason
                        .unwrap_or_else(|| "Pelanggaran ketentuan layanan.".to_string());
                    let until_str = susp
                        .suspended_until
                        .and_then(DateTime::<Utc>::from_timestamp_millis)
                        .map(|dt| {
                            if (dt - Utc::now()).num_days() > 300 {
                                "secara permanen".to_string()
                            } else {
                                format!("sampai {}", format_until_id(dt))
                            }
                        })
                        .unwrap_or_default();
                    return Err(AppError::Unprocessable(
                        format!("Akses pemesanan browser ini dibatasi {until_str}. Alasan: {reason}"),
                        "CUSTOMER_SUSPENDED",
                    ));
                }
            }
        }
    }

    let (open_mode, pay_window_mins, prep_mins, profit_mode): (String, i32, i32, String) = sqlx::query_as(
        "SELECT open_mode, pay_window_minutes, prep_minutes, profit_mode FROM store_config LIMIT 1",
    )
    .fetch_one(pool)
    .await?;

    let is_booking = booking.is_some_and(|b| b.is_scheduled_booking);
    if source == "qr" && !is_booking && !is_store_open_exec(pool, &open_mode).await? {
        return Err(AppError::Unprocessable(
            "Kedai sedang tutup saat ini".into(),
            "STORE_CLOSED",
        ));
    }

    let validated_booking = if let Some(b) = booking {
        validate_booking_slot(pool, &open_mode, fulfillment, b).await?
    } else {
        None
    };
    let (is_scheduled_booking, scheduled_pickup_time, scheduled_pickup_at) = match validated_booking {
        Some((t, dt)) => (true, Some(t), Some(dt)),
        None => (false, None, None),
    };

    // Collect distinct item IDs before starting the write transaction to minimize row-lock duration
    let mut menu_id_set = BTreeSet::new();
    let mut addon_id_set = BTreeSet::new();
    for l in lines_in {
        if l.qty <= 0 {
            return Err(AppError::BadRequest("Kuantitas minimal 1".into()));
        }
        menu_id_set.insert(l.menu_item_id);
        for aid in &l.addon_ids {
            addon_id_set.insert(*aid);
        }
    }
    let menu_ids_vec: Vec<Uuid> = menu_id_set.iter().copied().collect();
    let addon_ids_vec: Vec<Uuid> = addon_id_set.iter().copied().collect();

    struct LoadedMenu {
        slug: String,
        name: String,
        price_cents: i32,
        available: bool,
        stock: Option<i32>,
        track_daily_stock: bool,
        hpp_cents: i32,
    }
    struct LoadedAddon {
        slug: String,
        name: String,
        price_cents: i32,
        available: bool,
        stock: Option<i32>,
        track_daily_stock: bool,
        shared_stock_role: Option<String>,
        hpp_cents: i32,
    }

    type MenuRow = (Uuid, String, String, i32, bool, Option<i32>, bool, bool);
    let menu_rows = sqlx::query_as::<_, MenuRow>(
        "SELECT id, slug, name, price_cents, available, stock, track_daily_stock, is_archived
         FROM menu_items WHERE id = ANY($1)",
    )
    .bind(&menu_ids_vec)
    .fetch_all(pool)
    .await?;

    let menu_hpp_rows = sqlx::query_as::<_, (Uuid, i32)>(
        "SELECT DISTINCT ON (menu_item_id) menu_item_id, hpp_cents
         FROM product_costs
         WHERE menu_item_id = ANY($1)
         ORDER BY menu_item_id, effective_from DESC",
    )
    .bind(&menu_ids_vec)
    .fetch_all(pool)
    .await?;
    let menu_hpp_map: HashMap<Uuid, i32> = menu_hpp_rows.into_iter().collect();

    let mut menu_map: HashMap<Uuid, LoadedMenu> = HashMap::with_capacity(menu_rows.len());
    for row in menu_rows {
        if row.7 {
            return Err(AppError::Unprocessable(
                format!("Menu '{}' sudah tidak tersedia", row.2),
                "MENU_UNAVAILABLE",
            ));
        }
        menu_map.insert(
            row.0,
            LoadedMenu {
                slug: row.1,
                name: row.2,
                price_cents: row.3,
                available: row.4,
                stock: row.5,
                track_daily_stock: row.6,
                hpp_cents: *menu_hpp_map.get(&row.0).unwrap_or(&0),
            },
        );
    }
    for mid in &menu_ids_vec {
        if !menu_map.contains_key(mid) {
            return Err(AppError::NotFound("Menu tidak ditemukan".into()));
        }
    }

    let mut addon_map: HashMap<Uuid, LoadedAddon> = HashMap::new();
    if !addon_ids_vec.is_empty() {
        type AddonRow = (Uuid, String, String, i32, bool, Option<i32>, bool, Option<String>, bool);
        let addon_rows = sqlx::query_as::<_, AddonRow>(
            "SELECT id, slug, name, price_cents, available, stock, track_daily_stock, shared_stock_role, is_archived
             FROM addons WHERE id = ANY($1)",
        )
        .bind(&addon_ids_vec)
        .fetch_all(pool)
        .await?;

        let addon_hpp_rows = sqlx::query_as::<_, (Uuid, i32)>(
            "SELECT DISTINCT ON (addon_id) addon_id, hpp_cents
             FROM addon_costs
             WHERE addon_id = ANY($1)
             ORDER BY addon_id, effective_from DESC",
        )
        .bind(&addon_ids_vec)
        .fetch_all(pool)
        .await?;
        let addon_hpp_map: HashMap<Uuid, i32> = addon_hpp_rows.into_iter().collect();

        for row in addon_rows {
            if row.8 {
                return Err(AppError::Unprocessable(
                    format!("Add-on '{}' sudah tidak tersedia", row.2),
                    "MENU_UNAVAILABLE",
                ));
            }
            addon_map.insert(
                row.0,
                LoadedAddon {
                    slug: row.1,
                    name: row.2,
                    price_cents: row.3,
                    available: row.4,
                    stock: row.5,
                    track_daily_stock: row.6,
                    shared_stock_role: row.7,
                    hpp_cents: *addon_hpp_map.get(&row.0).unwrap_or(&0),
                },
            );
        }
        for aid in &addon_ids_vec {
            if !addon_map.contains_key(aid) {
                return Err(AppError::NotFound("Add-on tidak ditemukan".into()));
            }
        }
    }

    let is_trial: bool = sqlx::query_scalar("SELECT is_trial FROM platform_config LIMIT 1")
        .fetch_optional(pool)
        .await?
        .unwrap_or(false);

    struct ResolvedLine {
        variant_key: String,
        name: String,
        unit_price: i32,
        qty: i32,
        unit_hpp: i32,
        addons: Vec<(String, i32)>,
    }

    let mut resolved = Vec::with_capacity(lines_in.len());
    let mut subtotal_cents: i32 = 0;
    let mut total_qty: i32 = 0;
    let mut usage = StockUsageSnapshot::default();

    for l in lines_in {
        let m = &menu_map[&l.menu_item_id];
        if !m.available {
            return Err(AppError::Unprocessable(
                format!("Menu '{}' sedang habis", m.name),
                "MENU_UNAVAILABLE",
            ));
        }

        let mut unit_price = m.price_cents;
        let mut unit_hpp = m.hpp_cents;
        let mut addon_slugs = Vec::new();
        let mut addons_resolved = Vec::new();
        let mut rice_count: i32 = 0;
        let mut egg_count: i32 = 0;

        for aid in &l.addon_ids {
            let a = &addon_map[aid];
            if !a.available {
                return Err(AppError::Unprocessable(
                    format!("Add-on '{}' sedang habis", a.name),
                    "MENU_UNAVAILABLE",
                ));
            }

            match a.shared_stock_role.as_deref() {
                Some("rice") => rice_count += 1,
                Some("egg") => egg_count += 1,
                _ => {
                    let tracked = a.track_daily_stock || a.stock.is_some();
                    if tracked {
                        *usage.addon.entry(*aid).or_insert(0) += l.qty;
                    }
                }
            }

            unit_price += a.price_cents;
            unit_hpp += a.hpp_cents;
            addon_slugs.push(a.slug.clone());
            addons_resolved.push((a.name.clone(), a.price_cents));
        }

        let menu_tracked = m.track_daily_stock || m.stock.is_some();
        if menu_tracked {
            let portions_per_unit = (1 + rice_count).max(1 + egg_count);
            *usage.menu.entry(l.menu_item_id).or_insert(0) += portions_per_unit * l.qty;
        }

        addon_slugs.sort();
        let variant_key = if addon_slugs.is_empty() {
            m.slug.clone()
        } else {
            format!("{}+{}", m.slug, addon_slugs.join("+"))
        };

        total_qty += l.qty;
        subtotal_cents += unit_price * l.qty;
        resolved.push(ResolvedLine {
            variant_key,
            name: m.name.clone(),
            unit_price,
            qty: l.qty,
            unit_hpp,
            addons: addons_resolved,
        });
    }

    // Validate stock availability across all lines
    let mut shortages: Vec<String> = Vec::new();
    for (mid, needed) in &usage.menu {
        let m = &menu_map[mid];
        if let Some(avail) = m.stock {
            if avail < *needed {
                shortages.push(format!("{} (sisa {})", m.name, avail.max(0)));
            }
        }
    }
    for (aid, needed) in &usage.addon {
        let a = &addon_map[aid];
        if let Some(avail) = a.stock {
            if avail < *needed {
                shortages.push(format!("{} (sisa {})", a.name, avail.max(0)));
            }
        }
    }
    if !shortages.is_empty() {
        return Err(AppError::Unprocessable(
            format!("Stok tidak cukup: {}", shortages.join(", ")),
            "INSUFFICIENT_STOCK",
        ));
    }

    let platform_fee_cents = calculate_platform_fee_cents(source, total_qty, is_trial);
    let total_cents = subtotal_cents + platform_fee_cents;

    let (status, payment_status, cash_change, eta_at) = if source == "pos" {
        let change = if pay_method == "cash" {
            let received = cash_received_cents.unwrap_or(total_cents);
            if received < total_cents {
                return Err(AppError::BadRequest("Uang tunai kurang dari total pesanan".into()));
            }
            Some(received - total_cents)
        } else {
            None
        };
        let eta = Utc::now() + Duration::minutes(prep_mins as i64);
        ("cooking", "paid", change, Some(eta))
    } else {
        ("waiting", "unpaid", None, None)
    };

    let order_id = Uuid::new_v4();
    let pay_by = Utc::now() + Duration::minutes(pay_window_mins as i64);
    let stock_json = serde_json::to_value(&usage).ok();

    let mut tx = pool.begin().await?;

    // Generate daily queue number under advisory lock
    sqlx::query("SELECT pg_advisory_xact_lock(99887766)")
        .execute(&mut *tx)
        .await?;

    let queue_number: i32 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(queue_number), 0) + 1 FROM orders
         WHERE (created_at AT TIME ZONE 'Asia/Jakarta')::date = (NOW() AT TIME ZONE 'Asia/Jakarta')::date",
    )
    .fetch_one(&mut *tx)
    .await?;

    let ref_code = generate_short_ref_tx(&mut tx).await?;
    let qris_payload: Option<String> = None;

    sqlx::query(
        r#"
        INSERT INTO orders (
          id, queue_number, ref, customer_name, table_id, fulfillment, note,
          subtotal_cents, platform_fee_cents, total_cents, status, payment_status, pay_method, source, profit_mode,
          qris_payload, pay_window_minutes, prep_minutes, pay_by, eta_at,
          cash_received_cents, cash_change_cents, stock_deducted, created_by, browser_id,
          is_scheduled_booking, scheduled_pickup_time, scheduled_pickup_at
        ) VALUES (
          $1, $2, $3, $4, $5, $6::fulfillment_type, $7,
          $8, $9, $10, $11::order_status, $12::payment_status, $13::pay_method, $14::order_source, $15,
          $16, $17, $18, $19, $20,
          $21, $22, $23, $24, $25,
          $26, $27, $28
        )
        "#,
    )
    .bind(order_id)
    .bind(queue_number)
    .bind(&ref_code)
    .bind(customer_name.trim())
    .bind(table_id.trim())
    .bind(fulfillment)
    .bind(note.trim())
    .bind(subtotal_cents)
    .bind(platform_fee_cents)
    .bind(total_cents)
    .bind(status)
    .bind(payment_status)
    .bind(pay_method)
    .bind(source)
    .bind(&profit_mode)
    .bind(&qris_payload)
    .bind(pay_window_mins)
    .bind(prep_mins)
    .bind(pay_by)
    .bind(eta_at)
    .bind(cash_received_cents)
    .bind(cash_change)
    .bind(&stock_json)
    .bind(created_by)
    .bind(browser_id)
    .bind(is_scheduled_booking)
    .bind(&scheduled_pickup_time)
    .bind(scheduled_pickup_at)
    .execute(&mut *tx)
    .await?;

    for line in resolved {
        let line_id = Uuid::new_v4();
        sqlx::query(
            r#"
            INSERT INTO order_lines (id, order_id, variant_key, name, price_cents, qty, hpp_cents)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            "#,
        )
        .bind(line_id)
        .bind(order_id)
        .bind(&line.variant_key)
        .bind(&line.name)
        .bind(line.unit_price)
        .bind(line.qty)
        .bind(line.unit_hpp)
        .execute(&mut *tx)
        .await?;

        for (aname, aprice) in line.addons {
            sqlx::query(
                "INSERT INTO order_line_addons (order_line_id, addon_name, addon_price_cents) VALUES ($1, $2, $3)",
            )
            .bind(line_id)
            .bind(aname)
            .bind(aprice)
            .execute(&mut *tx)
            .await?;
        }
    }

    // Deduct tracked stock atomically at the end of the transaction so row locks are held minimally
    let mut any_stock_changed = false;
    let mut menu_deduct_ids: Vec<Uuid> = usage.menu.keys().copied().collect();
    menu_deduct_ids.sort();
    for mid in menu_deduct_ids {
        let needed = usage.menu[&mid];
        if menu_map[&mid].stock.is_some() && needed > 0 {
            let res = sqlx::query(
                "UPDATE menu_items
                 SET stock = stock - $2,
                     available = CASE WHEN stock - $2 <= 0 THEN FALSE ELSE available END,
                     sold_out_auto = CASE WHEN stock - $2 <= 0 THEN TRUE ELSE sold_out_auto END
                 WHERE id = $1 AND is_archived = FALSE AND available = TRUE AND stock IS NOT NULL AND stock >= $2",
            )
            .bind(mid)
            .bind(needed)
            .execute(&mut *tx)
            .await?;
            if res.rows_affected() == 0 {
                let cur = sqlx::query_as::<_, (String, bool, Option<i32>)>(
                    "SELECT name, available, stock FROM menu_items WHERE id = $1",
                )
                .bind(mid)
                .fetch_optional(&mut *tx)
                .await?;
                if let Some((name, avail, Some(s))) = cur {
                    if !avail {
                        return Err(AppError::Unprocessable(
                            format!("Menu '{name}' sedang habis"),
                            "MENU_UNAVAILABLE",
                        ));
                    }
                    return Err(AppError::Unprocessable(
                        format!("Stok tidak cukup: {name} (sisa {})", s.max(0)),
                        "INSUFFICIENT_STOCK",
                    ));
                }
                return Err(AppError::Unprocessable(
                    format!("Menu '{}' sedang habis", menu_map[&mid].name),
                    "MENU_UNAVAILABLE",
                ));
            }
            any_stock_changed = true;
        }
    }

    let mut addon_deduct_ids: Vec<Uuid> = usage.addon.keys().copied().collect();
    addon_deduct_ids.sort();
    for aid in addon_deduct_ids {
        let needed = usage.addon[&aid];
        if addon_map[&aid].stock.is_some() && needed > 0 {
            let res = sqlx::query(
                "UPDATE addons
                 SET stock = stock - $2,
                     available = CASE WHEN stock - $2 <= 0 THEN FALSE ELSE available END,
                     sold_out_auto = CASE WHEN stock - $2 <= 0 THEN TRUE ELSE sold_out_auto END
                 WHERE id = $1 AND is_archived = FALSE AND available = TRUE AND stock IS NOT NULL AND stock >= $2",
            )
            .bind(aid)
            .bind(needed)
            .execute(&mut *tx)
            .await?;
            if res.rows_affected() == 0 {
                let cur = sqlx::query_as::<_, (String, bool, Option<i32>)>(
                    "SELECT name, available, stock FROM addons WHERE id = $1",
                )
                .bind(aid)
                .fetch_optional(&mut *tx)
                .await?;
                if let Some((name, avail, Some(s))) = cur {
                    if !avail {
                        return Err(AppError::Unprocessable(
                            format!("Add-on '{name}' sedang habis"),
                            "MENU_UNAVAILABLE",
                        ));
                    }
                    return Err(AppError::Unprocessable(
                        format!("Stok tidak cukup: {name} (sisa {})", s.max(0)),
                        "INSUFFICIENT_STOCK",
                    ));
                }
                return Err(AppError::Unprocessable(
                    format!("Add-on '{}' sedang habis", addon_map[&aid].name),
                    "MENU_UNAVAILABLE",
                ));
            }
            any_stock_changed = true;
        }
    }

    tx.commit().await?;
    Ok((
        order_id,
        queue_number,
        ref_code,
        total_cents,
        qris_payload,
        pay_by.timestamp_millis(),
        any_stock_changed,
    ))
}

#[post("/orders")]
pub async fn create_order(
    req: HttpRequest,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<CreateOrderReq>,
) -> Result<HttpResponse, AppError> {
    let browser_id = extract_browser_id(&req).or_else(|| {
        body.browser_id
            .as_deref()
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 128
                    && s.chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            })
            .map(str::to_string)
    });
    let booking_input = if body.is_scheduled_booking {
        Some(BookingInput {
            is_scheduled_booking: true,
            scheduled_pickup_time: body.scheduled_pickup_time.clone(),
            scheduled_pickup_at: body
                .scheduled_pickup_at
                .and_then(DateTime::<Utc>::from_timestamp_millis),
        })
    } else {
        None
    };

    let (order_id, queue_number, ref_code, total_cents, qris_payload, pay_by, stock_changed) =
        insert_order_tx(
            pool.get_ref(),
            &body.customer_name,
            &body.table_id,
            &body.fulfillment,
            &body.note,
            &body.lines,
            "qris",
            "qr",
            None,
            None,
            browser_id.as_deref(),
            booking_input.as_ref(),
        )
        .await?;

    hub.publish(
        "order.created",
        serde_json::json!({
            "order_id": order_id,
            "queue_number": queue_number,
            "ref": ref_code,
            "customer_name": body.customer_name.trim(),
            "total_cents": total_cents,
            "source": "qr",
            "payment_status": "unpaid",
            "is_scheduled_booking": body.is_scheduled_booking,
            "scheduled_pickup_time": body.scheduled_pickup_time,
            "scheduled_pickup_at": body.scheduled_pickup_at,
        }),
    )
    .await;

    if stock_changed {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    Ok(HttpResponse::Created().json(serde_json::json!({
        "id": order_id,
        "queue_number": queue_number,
        "ref": ref_code,
        "total_cents": total_cents,
        "qris_payload": qris_payload,
        "pay_by": pay_by,
        "status": "waiting",
        "payment_status": "unpaid",
        "is_scheduled_booking": body.is_scheduled_booking,
        "scheduled_pickup_time": body.scheduled_pickup_time,
        "scheduled_pickup_at": body.scheduled_pickup_at,
    })))
}

#[derive(Deserialize)]
pub struct LookupOrderQuery {
    #[serde(rename = "ref")]
    pub ref_code: String,
}

#[get("/orders/lookup")]
pub async fn lookup_order_by_ref(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    query: web::Query<LookupOrderQuery>,
) -> Result<HttpResponse, AppError> {
    let q = query
        .ref_code
        .trim()
        .trim_start_matches('#')
        .to_uppercase();
    if q.is_empty() {
        return Err(AppError::BadRequest("Kode order wajib diisi".into()));
    }
    let prefixed = format!("DM-{q}");
    let suffix_pat = format!("DM-%-{q}");

    let order_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM orders WHERE UPPER(ref) = $1 OR UPPER(ref) = $2 OR UPPER(ref) LIKE $3 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&q)
    .bind(&prefixed)
    .bind(&suffix_pat)
    .fetch_optional(pool.get_ref())
    .await?;

    let order_id = order_id.ok_or_else(|| {
        AppError::NotFound(
            "Kode order tidak ditemukan. Periksa kembali kode di struk atau bukti bayarmu.".into(),
        )
    })?;

    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Ok().json(dto))
}

async fn expire_order_if_lapsed(
    pool: &PgPool,
    hub: &RealtimeHub,
    _push: &PushService,
    order_id: Uuid,
) -> Result<(), AppError> {
    let mut tx = pool.begin().await?;
    let expired_row: Option<(String, Option<String>)> = sqlx::query_as(
        "UPDATE orders
         SET status = 'cancelled',
             canceled = TRUE,
             cancel_reason = 'Melewati batas waktu pembayaran',
             canceled_at = NOW()
         WHERE id = $1
           AND source = 'qr'
           AND is_scheduled_booking = FALSE
           AND status = 'waiting'
           AND canceled = FALSE
           AND payment_status IN ('unpaid', 'rejected')
           AND pay_by <= NOW()
         RETURNING payment_status::text, browser_id",
    )
    .bind(order_id)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some((pay_st, browser_id)) = expired_row {
        let restored = restore_order_stock_tx(&mut tx, order_id).await?;
        let mut suspended_info: Option<(String, i64, String)> = None;
        if pay_st == "unpaid" {
            if let Some(ref bid) = browser_id {
                if let Some((until, reason)) = record_unpaid_cancel_tx(&mut tx, bid).await? {
                    suspended_info = Some((bid.clone(), until.timestamp_millis(), reason));
                }
            }
        }
        tx.commit().await?;

        hub.publish(
            "order.cancelled",
            serde_json::json!({
                "order_id": order_id,
                "cancel_reason": "Melewati batas waktu pembayaran",
            }),
        )
        .await;
        hub.publish(
            "order.status_changed",
            serde_json::json!({
                "order_id": order_id,
                "status": "cancelled",
                "updated_at": Utc::now().timestamp_millis(),
            }),
        )
        .await;
        if restored {
            hub.publish("stock.updated", serde_json::json!({})).await;
        }
        if let Some((bid, until_ms, reason)) = suspended_info {
            hub.publish(
                "customer.suspended",
                serde_json::json!({
                    "browser_id": bid,
                    "suspended_until": until_ms,
                    "suspend_category": "unpaid_cancel",
                    "suspend_reason": reason,
                }),
            )
            .await;
        }
    } else {
        tx.rollback().await?;
    }

    Ok(())
}

#[get("/orders/{id}")]
pub async fn get_order(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    let _ = expire_order_if_lapsed(pool.get_ref(), hub.get_ref(), push.get_ref(), order_id).await;
    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Ok().json(dto))
}

#[post("/orders/{id}/expire")]
pub async fn expire_order(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    expire_order_if_lapsed(pool.get_ref(), hub.get_ref(), push.get_ref(), order_id).await?;
    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Ok().json(dto))
}

#[derive(Deserialize)]
pub struct CustomerCancelReq {
    pub reason: String,
}

#[post("/orders/{id}/cancel")]
pub async fn cancel_order_by_customer(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
    body: web::Json<CustomerCancelReq>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    let reason = body.reason.trim();
    if reason.chars().count() < 10 {
        return Err(AppError::BadRequest(
            "Alasan pembatalan minimal 10 karakter".into(),
        ));
    }
    let clean_reason: String = reason.chars().take(200).collect();

    let mut tx = pool.begin().await?;

    let row: Option<(String, String, bool, String, i32, i32, String)> = sqlx::query_as(
        "SELECT status::text, payment_status::text, canceled, source::text, total_cents, queue_number, customer_name
         FROM orders
         WHERE id = $1
         FOR UPDATE",
    )
    .bind(order_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((status, payment_status, canceled, source, total_cents, queue_number, customer_name)) =
        row
    else {
        return Err(AppError::NotFound("Pesanan tidak ditemukan".into()));
    };

    if source != "qr" || canceled || status != "waiting" || payment_status != "claimed" {
        return Err(AppError::Unprocessable(
            "Pesanan sudah diproses atau tidak dapat dibatalkan".into(),
            "CANCEL_BLOCKED",
        ));
    }

    sqlx::query(
        "UPDATE orders
         SET status = 'cancelled',
             canceled = TRUE,
             cancel_reason = $2,
             canceled_at = NOW()
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(&clean_reason)
    .execute(&mut *tx)
    .await?;

    let restored = restore_order_stock_tx(&mut tx, order_id).await?;

    let has_refund: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM disputes WHERE order_id = $1 AND type = 'refund')",
    )
    .bind(order_id)
    .fetch_one(&mut *tx)
    .await?;

    let created_dispute_id = if !has_refund {
        let dispute_id = Uuid::new_v4();
        sqlx::query(
            r#"
            INSERT INTO disputes (
                id, order_id, type, status, amount_cents, reason, reason_label, description, photo_keys
            ) VALUES (
                $1, $2, 'refund', 'open', $3, 'customer_cancel_15s',
                'Pembatalan pelanggan dalam 15 detik', $4, '[]'::jsonb
            )
            "#,
        )
        .bind(dispute_id)
        .bind(order_id)
        .bind(total_cents)
        .bind(&clean_reason)
        .execute(&mut *tx)
        .await?;
        Some(dispute_id)
    } else {
        None
    };

    tx.commit().await?;

    hub.publish(
        "order.cancelled",
        serde_json::json!({
            "order_id": order_id,
            "cancel_reason": &clean_reason,
        }),
    )
    .await;
    hub.publish(
        "order.status_changed",
        serde_json::json!({
            "order_id": order_id,
            "status": "cancelled",
            "updated_at": Utc::now().timestamp_millis(),
        }),
    )
    .await;
    if restored {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    if let Some(dispute_id) = created_dispute_id {
        hub.publish(
            "dispute.updated",
            serde_json::json!({
                "dispute_id": dispute_id,
                "order_id": order_id,
                "type": "refund",
                "status": "open",
                "amount_cents": total_cents,
                "queue_number": queue_number,
                "customer_name": &customer_name,
            }),
        )
        .await;
        push.notify_staff(
            pool.get_ref(),
            "Pembatalan Pesanan & Refund",
            &format!(
                "Antrean #{:02} ({}) membatalkan pesanan (Rp{}). Masuk antrean refund.",
                queue_number, customer_name, total_cents
            ),
            "/owner/disputes",
            &format!("dispute-{dispute_id}"),
        )
        .await;
    }

    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Ok().json(dto))
}

#[post("/orders/{id}/cancel-booking")]
pub async fn cancel_booking_by_customer(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
    body: web::Json<CustomerCancelReq>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    let reason = body.reason.trim();
    if reason.chars().count() < 10 {
        return Err(AppError::BadRequest(
            "Alasan pembatalan minimal 10 karakter".into(),
        ));
    }
    let clean_reason: String = reason.chars().take(200).collect();

    let mut tx = pool.begin().await?;

    #[derive(sqlx::FromRow)]
    struct BookingCancelRow {
        status: String,
        payment_status: String,
        canceled: bool,
        source: String,
        total_cents: i32,
        queue_number: i32,
        customer_name: String,
        is_scheduled_booking: bool,
        scheduled_pickup_at: Option<DateTime<Utc>>,
        booking_ready_at: Option<DateTime<Utc>>,
        proof_object_key: Option<String>,
    }

    let row = sqlx::query_as::<_, BookingCancelRow>(
        "SELECT status::text AS status, payment_status::text AS payment_status, canceled,
                source::text AS source, total_cents, queue_number, customer_name,
                is_scheduled_booking, scheduled_pickup_at, booking_ready_at, proof_object_key
         FROM orders
         WHERE id = $1
         FOR UPDATE",
    )
    .bind(order_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Pesanan tidak ditemukan".into()))?;

    if !row.is_scheduled_booking || row.source != "qr" || row.canceled || !matches!(row.status.as_str(), "waiting" | "cooking") {
        return Err(AppError::Unprocessable(
            "Pesanan booking sudah selesai atau tidak dapat dibatalkan".into(),
            "CANCEL_BLOCKED",
        ));
    }

    if row.booking_ready_at.is_some() {
        return Err(AppError::Unprocessable(
            "Pesanan booking sudah selesai dibuat dan siap diambil sehingga tidak dapat dibatalkan.".into(),
            "BOOKING_READY_LOCKED",
        ));
    }

    let cutoff_hours: i32 = sqlx::query_scalar(
        "SELECT booking_cancel_cutoff_hours FROM store_config LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await?;

    let scheduled_at = row.scheduled_pickup_at.ok_or_else(|| {
        AppError::Unprocessable("Jadwal pengambilan booking tidak ditemukan".into(), "CANCEL_BLOCKED")
    })?;
    if Utc::now() > scheduled_at - Duration::hours(cutoff_hours as i64) {
        return Err(AppError::Unprocessable(
            format!("Batas waktu pembatalan booking maksimal {cutoff_hours} jam sebelum jam pengambilan."),
            "BOOKING_CUTOFF_PASSED",
        ));
    }

    sqlx::query(
        "UPDATE orders
         SET status = 'cancelled',
             canceled = TRUE,
             cancel_reason = $2,
             canceled_at = NOW(),
             cancelled_via_booking = TRUE
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(&clean_reason)
    .execute(&mut *tx)
    .await?;

    let restored = restore_order_stock_tx(&mut tx, order_id).await?;

    let has_proof = row.proof_object_key.is_some()
        || matches!(row.payment_status.as_str(), "claimed" | "paid");
    let created_dispute_id = if has_proof {
        let has_refund: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM disputes WHERE order_id = $1 AND type = 'refund')",
        )
        .bind(order_id)
        .fetch_one(&mut *tx)
        .await?;

        if !has_refund {
            let dispute_id = Uuid::new_v4();
            sqlx::query(
                r#"
                INSERT INTO disputes (
                    id, order_id, type, status, amount_cents, refund_amount_cents,
                    reason, reason_label, description, photo_keys
                ) VALUES (
                    $1, $2, 'refund', 'open', $3, $3,
                    'booking_cancel', 'Pembatalan booking oleh pelanggan', $4, '[]'::jsonb
                )
                "#,
            )
            .bind(dispute_id)
            .bind(order_id)
            .bind(row.total_cents)
            .bind(&clean_reason)
            .execute(&mut *tx)
            .await?;
            Some(dispute_id)
        } else {
            None
        }
    } else {
        None
    };

    tx.commit().await?;

    hub.publish(
        "order.cancelled",
        serde_json::json!({
            "order_id": order_id,
            "cancel_reason": &clean_reason,
            "is_scheduled_booking": true,
            "cancelled_via_booking": true,
        }),
    )
    .await;
    hub.publish(
        "order.status_changed",
        serde_json::json!({
            "order_id": order_id,
            "status": "cancelled",
            "is_scheduled_booking": true,
            "cancelled_via_booking": true,
            "updated_at": Utc::now().timestamp_millis(),
        }),
    )
    .await;
    if restored {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    if let Some(dispute_id) = created_dispute_id {
        hub.publish(
            "dispute.updated",
            serde_json::json!({
                "dispute_id": dispute_id,
                "order_id": order_id,
                "type": "refund",
                "status": "open",
                "amount_cents": row.total_cents,
                "queue_number": row.queue_number,
                "customer_name": &row.customer_name,
            }),
        )
        .await;
        push.notify_staff(
            pool.get_ref(),
            "Pembatalan Booking & Refund",
            &format!(
                "Booking #{:02} ({}) dibatalkan pelanggan (Rp{}). Masuk antrean refund WA.",
                row.queue_number, row.customer_name, row.total_cents
            ),
            "/owner/disputes",
            &format!("dispute-{dispute_id}"),
        )
        .await;
    }

    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Ok().json(dto))
}

#[derive(Deserialize)]
pub struct UploadUrlReq {
    pub content_type: String,
    pub file_size_bytes: u64,
}

#[post("/orders/{id}/proof/upload-url")]
pub async fn request_proof_upload_url(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    path: web::Path<Uuid>,
    body: web::Json<UploadUrlReq>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    let row = sqlx::query_as::<_, (String, String, chrono::DateTime<Utc>, bool)>(
        "SELECT status::text, payment_status::text, pay_by, is_scheduled_booking FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_optional(pool.get_ref())
    .await?
    .ok_or_else(|| AppError::NotFound("Pesanan tidak ditemukan".into()))?;

    if row.0 == "cancelled" {
        return Err(AppError::BadRequest("Pesanan sudah dibatalkan".into()));
    }
    if row.1 == "paid" || row.1 == "claimed" {
        return Err(AppError::Unprocessable(
            "Bukti pembayaran sudah pernah dikirim".into(),
            "PROOF_ALREADY_SUBMITTED",
        ));
    }
    if !row.3 && row.1 == "unpaid" && row.2 < Utc::now() {
        return Err(AppError::Unprocessable(
            "Waktu pembayaran telah habis".into(),
            "PAY_WINDOW_EXPIRED",
        ));
    }

    let presigned = r2
        .presign_put(
            UploadContext::OrderProof(order_id),
            &body.content_type,
            body.file_size_bytes,
        )
        .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "upload_url": presigned.upload_url,
        "object_key": presigned.object_key,
        "expires_at": presigned.expires_at_ms,
    })))
}

#[derive(Deserialize)]
pub struct ConfirmProofReq {
    pub object_key: String,
}

#[post("/orders/{id}/proof/confirm")]
pub async fn confirm_proof(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
    body: web::Json<ConfirmProofReq>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    let expected_prefix = format!("proofs/orders/{order_id}/");
    if !r2.matches_prefix(&body.object_key, &expected_prefix) {
        return Err(AppError::BadRequest("object_key tidak sesuai dengan order".into()));
    }

    let updated: Option<(i32, String, String, i32, bool)> = sqlx::query_as(
        r#"
        UPDATE orders
        SET proof_object_key = $1,
            proof_at = NOW(),
            proof_expires_at = NOW() + INTERVAL '7 days',
            payment_status = 'claimed',
            proof_reject_reason = NULL
        WHERE id = $2 AND status != 'cancelled' AND payment_status IN ('unpaid', 'rejected')
        RETURNING queue_number, ref, customer_name, total_cents, is_scheduled_booking
        "#,
    )
    .bind(&body.object_key)
    .bind(order_id)
    .fetch_optional(pool.get_ref())
    .await?;

    let Some((queue_number, ref_code, customer_name, total_cents, is_scheduled_booking)) = updated else {
        return Err(AppError::Unprocessable(
            "Pesanan tidak ditemukan, dibatalkan, atau bukti sudah dikirim".into(),
            "PROOF_ALREADY_SUBMITTED",
        ));
    };

    let proof_at = Utc::now().timestamp_millis();
    hub.publish(
        "payment.claimed",
        serde_json::json!({
            "order_id": order_id,
            "proof_at": proof_at,
            "queue_number": queue_number,
            "ref": ref_code,
            "customer_name": customer_name,
            "total_cents": total_cents,
            "is_scheduled_booking": is_scheduled_booking,
        }),
    )
    .await;

    let push_url = if is_scheduled_booking {
        "/owner/orders/booking"
    } else {
        "/owner/orders"
    };
    push.notify_staff(
        pool.get_ref(),
        if is_scheduled_booking {
            "Bukti Pembayaran Booking Masuk"
        } else {
            "Bukti Pembayaran Masuk"
        },
        "Pelanggan telah mengirim bukti pembayaran QRIS. Silakan verifikasi.",
        push_url,
        &format!("proof-{order_id}"),
    )
    .await;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "payment_status": "claimed",
        "proof_at": proof_at,
    })))
}

#[post("/orders/{id}/disputes/proof/upload-url")]
pub async fn request_dispute_proof_upload_url(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    path: web::Path<Uuid>,
    body: web::Json<UploadUrlReq>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM orders WHERE id = $1)")
        .bind(order_id)
        .fetch_one(pool.get_ref())
        .await?;
    if !exists {
        return Err(AppError::NotFound("Pesanan tidak ditemukan".into()));
    }

    let presigned = r2
        .presign_put(
            UploadContext::DisputeProof(order_id),
            &body.content_type,
            body.file_size_bytes,
        )
        .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "upload_url": presigned.upload_url,
        "object_key": presigned.object_key,
        "expires_at": presigned.expires_at_ms,
    })))
}

#[derive(Deserialize)]
pub struct CreateDisputeReq {
    #[serde(rename = "type")]
    pub kind: String, // "complain" | "refund"
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub reason_label: String,
    pub description: String,
    pub proof_object_key: Option<String>,
    #[serde(default)]
    pub proof_object_keys: Vec<String>,
}

fn default_reason_label(kind: &str, reason: &str) -> &'static str {
    match (kind, reason) {
        ("refund", "late") => "Pesanan melewati estimasi waktu",
        ("refund", "damaged") => "Pesanan rusak",
        ("refund", "wrong_order") => "Kesalahan pesanan (tidak sesuai paket dipilih)",
        ("refund", _) => "Lainnya (dll)",
        (_, "service") => "Pelayanan atau antrean",
        (_, "food") => "Rasa atau kualitas makanan",
        (_, "payment") => "Masalah pembayaran",
        _ => "Lainnya",
    }
}

#[derive(sqlx::FromRow)]
struct RefundOrderCheckRow {
    total_cents: i32,
    status: String,
    payment_status: String,
    source: String,
    queue_number: i32,
    customer_name: String,
    cancel_reason: Option<String>,
    eta_at: Option<DateTime<Utc>>,
    prep_minutes: i32,
    created_at: DateTime<Utc>,
    proof_at: Option<DateTime<Utc>>,
    done_at: Option<DateTime<Utc>>,
    updated_at: DateTime<Utc>,
    is_scheduled_booking: bool,
    scheduled_pickup_at: Option<DateTime<Utc>>,
    booking_ready_at: Option<DateTime<Utc>>,
}

#[derive(Debug, PartialEq, Eq)]
enum CustomerRefundEligibility {
    ConfirmTimeout,
    LatePrep,
}

fn evaluate_customer_refund_eligibility(
    row: &RefundOrderCheckRow,
    confirm_window_minutes: i32,
) -> Result<CustomerRefundEligibility, AppError> {
    let is_confirm_timeout_cancelled = !row.is_scheduled_booking
        && row.source == "qr"
        && row.status == "cancelled"
        && row.payment_status == "claimed"
        && row
            .cancel_reason
            .as_deref()
            .unwrap_or("")
            .starts_with("Melewati batas waktu konfirmasi");

    let confirm_deadline = row.proof_at.unwrap_or(row.created_at)
        + Duration::minutes(confirm_window_minutes.clamp(1, 60) as i64);
    let is_confirm_timeout_pending = !row.is_scheduled_booking
        && row.source == "qr"
        && row.status == "waiting"
        && row.payment_status == "claimed"
        && Utc::now() >= confirm_deadline;

    if is_confirm_timeout_cancelled || is_confirm_timeout_pending {
        return Ok(CustomerRefundEligibility::ConfirmTimeout);
    }

    if row.payment_status == "paid" && (row.status == "cooking" || row.status == "done") {
        if row.is_scheduled_booking {
            if let Some(scheduled_at) = row.scheduled_pickup_at {
                let check_at = row.booking_ready_at.unwrap_or_else(Utc::now);
                if check_at > scheduled_at {
                    return Ok(CustomerRefundEligibility::LatePrep);
                }
            }
        } else {
            let deadline = row
                .eta_at
                .unwrap_or_else(|| row.created_at + Duration::minutes(row.prep_minutes as i64));
            let check_at = if row.status == "done" {
                row.done_at.unwrap_or(row.updated_at)
            } else {
                Utc::now()
            };
            if check_at > deadline {
                return Ok(CustomerRefundEligibility::LatePrep);
            }
        }
    }

    Err(AppError::Unprocessable(
        "Pengajuan refund hanya berlaku apabila waktu penyiapan pesanan melewati batas estimasi waktu atau bukti pembayaran tidak divalidasi Kedai dalam rentang waktu yang ditetapkan.".into(),
        "REFUND_NOT_ELIGIBLE",
    ))
}

#[derive(Deserialize)]
pub struct CustomerRefundRequestBody {
    #[serde(default)]
    pub reason: Option<String>,
}

/// Customer-initiated WhatsApp refund request (eligible only for confirm_timeout or late preparation).
#[post("/orders/{id}/refund-request")]
pub async fn request_customer_refund(
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
    body: Option<web::Json<CustomerRefundRequestBody>>,
) -> Result<HttpResponse, AppError> {
    let _requested_reason = body.as_ref().and_then(|b| b.reason.as_deref());
    let order_id = path.into_inner();
    let _ = expire_order_if_lapsed(pool.get_ref(), hub.get_ref(), push.get_ref(), order_id).await;

    let mut tx = pool.begin().await?;

    let row = sqlx::query_as::<_, RefundOrderCheckRow>(
        "SELECT total_cents, status::text AS status, payment_status::text AS payment_status,
                source::text AS source, queue_number, customer_name, cancel_reason,
                eta_at, prep_minutes, created_at, proof_at, done_at, updated_at,
                is_scheduled_booking, scheduled_pickup_at, booking_ready_at
         FROM orders
         WHERE id = $1
         FOR UPDATE",
    )
    .bind(order_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Pesanan tidak ditemukan".into()))?;

    let confirm_window_minutes: i32 =
        sqlx::query_scalar("SELECT confirm_window_minutes FROM store_config LIMIT 1")
            .fetch_optional(&mut *tx)
            .await?
            .unwrap_or(10)
            .clamp(1, 60);

    let existing: Option<(Uuid, String, i32, String)> = sqlx::query_as(
        "SELECT id, status::text, amount_cents, reason
         FROM disputes
         WHERE order_id = $1
           AND type = 'refund'
           AND status IN ('open', 'reviewing', 'approved', 'resolved')
         ORDER BY created_at DESC
         LIMIT 1",
    )
    .bind(order_id)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some((eid, est, eamt, ereason)) = existing {
        if est == "resolved" {
            return Err(AppError::Conflict(
                "Pengajuan refund untuk pesanan ini sudah diselesaikan".into(),
            ));
        }
        tx.commit().await?;
        return Ok(HttpResponse::Ok().json(serde_json::json!({
            "id": eid,
            "status": est,
            "amount_cents": eamt,
            "reason": ereason,
            "already_exists": true,
        })));
    }

    let eligibility = evaluate_customer_refund_eligibility(&row, confirm_window_minutes)?;
    let mut cancelled_now = false;
    let mut stock_restored = false;
    let cancel_reason_text = format!(
        "Melewati batas waktu konfirmasi pembayaran kasir ({confirm_window_minutes} menit)"
    );
    if eligibility == CustomerRefundEligibility::ConfirmTimeout && row.status == "waiting" {
        let cancel_res = sqlx::query(
            "UPDATE orders
             SET status = 'cancelled',
                 canceled = TRUE,
                 cancel_reason = $2,
                 canceled_at = NOW()
             WHERE id = $1
               AND status = 'waiting'
               AND canceled = FALSE",
        )
        .bind(order_id)
        .bind(&cancel_reason_text)
        .execute(&mut *tx)
        .await?;
        if cancel_res.rows_affected() > 0 {
            cancelled_now = true;
            stock_restored = restore_order_stock_tx(&mut tx, order_id).await?;
        }
    }
    let (reason_key, reason_label, description) = match eligibility {
        CustomerRefundEligibility::ConfirmTimeout => (
            "confirm_timeout",
            "Bukti pembayaran tidak divalidasi tepat waktu",
            "Pelanggan mengajukan refund via WhatsApp karena bukti pembayaran tidak divalidasi Kedai dalam batas waktu konfirmasi.",
        ),
        CustomerRefundEligibility::LatePrep => (
            "late",
            "Pesanan melewati estimasi waktu",
            "Pelanggan mengajukan refund via WhatsApp karena waktu penyiapan pesanan melewati batas estimasi waktu.",
        ),
    };

    let dispute_id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO disputes (
            id, order_id, type, status, amount_cents, refund_amount_cents,
            reason, reason_label, description, photo_keys
        ) VALUES (
            $1, $2, 'refund', 'open', $3, $3,
            $4, $5, $6, '[]'::jsonb
        )
        "#,
    )
    .bind(dispute_id)
    .bind(order_id)
    .bind(row.total_cents)
    .bind(reason_key)
    .bind(reason_label)
    .bind(description)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    if cancelled_now {
        hub.publish(
            "order.cancelled",
            serde_json::json!({
                "order_id": order_id,
                "cancel_reason": &cancel_reason_text,
            }),
        )
        .await;
        hub.publish(
            "order.status_changed",
            serde_json::json!({
                "order_id": order_id,
                "status": "cancelled",
                "updated_at": Utc::now().timestamp_millis(),
            }),
        )
        .await;
        if stock_restored {
            hub.publish("stock.updated", serde_json::json!({})).await;
        }
    }

    hub.publish(
        "dispute.updated",
        serde_json::json!({
            "dispute_id": dispute_id,
            "order_id": order_id,
            "type": "refund",
            "status": "open",
            "amount_cents": row.total_cents,
            "queue_number": row.queue_number,
            "customer_name": &row.customer_name,
            "reason": reason_key,
        }),
    )
    .await;

    push.notify_staff(
        pool.get_ref(),
        "Pengajuan Refund Baru",
        &format!(
            "Antrean #{:02} ({}) mengajukan refund Rp{} via WhatsApp.",
            row.queue_number, row.customer_name, row.total_cents
        ),
        "/owner/disputes",
        &format!("dispute-{dispute_id}"),
    )
    .await;

    Ok(HttpResponse::Created().json(serde_json::json!({
        "id": dispute_id,
        "status": "open",
        "amount_cents": row.total_cents,
        "reason": reason_key,
        "already_exists": false,
    })))
}

#[post("/orders/{id}/disputes")]
pub async fn create_dispute(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
    body: web::Json<CreateDisputeReq>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    if !matches!(body.kind.as_str(), "complain" | "refund") {
        return Err(AppError::BadRequest("Tipe sengketa tidak valid".into()));
    }
    let desc = body.description.trim();
    if desc.len() < 10 {
        return Err(AppError::BadRequest("Detail kendala minimal 10 karakter".into()));
    }

    let mut keys: Vec<String> = body
        .proof_object_keys
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if keys.is_empty() {
        if let Some(ref single) = body.proof_object_key {
            let trimmed = single.trim();
            if !trimmed.is_empty() {
                keys.push(trimmed.to_string());
            }
        }
    }
    if keys.is_empty() {
        return Err(AppError::BadRequest("Minimal 1 foto bukti wajib dilampirkan".into()));
    }
    if keys.len() > 3 {
        return Err(AppError::BadRequest("Maksimal 3 foto bukti".into()));
    }

    let expected_prefix = format!("proofs/disputes/{order_id}/");
    for k in &keys {
        if !r2.matches_prefix(k, &expected_prefix) {
            return Err(AppError::BadRequest("object_key bukti sengketa tidak valid".into()));
        }
    }

    let order_row = sqlx::query_as::<_, RefundOrderCheckRow>(
        "SELECT total_cents, status::text AS status, payment_status::text AS payment_status,
                source::text AS source, queue_number, customer_name, cancel_reason,
                eta_at, prep_minutes, created_at, proof_at, done_at, updated_at,
                is_scheduled_booking, scheduled_pickup_at, booking_ready_at
         FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_optional(pool.get_ref())
    .await?
    .ok_or_else(|| AppError::NotFound("Pesanan tidak ditemukan".into()))?;

    if body.kind == "refund" {
        let confirm_window_minutes: i32 =
            sqlx::query_scalar("SELECT confirm_window_minutes FROM store_config LIMIT 1")
                .fetch_optional(pool.get_ref())
                .await?
                .unwrap_or(10)
                .clamp(1, 60);
        evaluate_customer_refund_eligibility(&order_row, confirm_window_minutes)?;
    }

    // Check duplicate active dispute of the same type
    let blocked: bool = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM disputes
            WHERE order_id = $1
              AND type = $2::dispute_type
              AND (status IN ('open', 'reviewing', 'approved') OR (type = 'refund' AND status = 'resolved'))
        )",
    )
    .bind(order_id)
    .bind(&body.kind)
    .fetch_one(pool.get_ref())
    .await?;

    if blocked {
        return Err(AppError::Conflict(
            "Pengajuan serupa sedang diproses atau sudah diselesaikan".into(),
        ));
    }

    // Whole-order refund only
    let amount_cents = if body.kind == "refund" { order_row.total_cents } else { 0 };
    let reason = if body.reason.trim().is_empty() {
        "other".to_string()
    } else {
        body.reason.trim().to_string()
    };
    let reason_label = if body.reason_label.trim().is_empty() {
        default_reason_label(&body.kind, &reason).to_string()
    } else {
        body.reason_label.trim().to_string()
    };

    let primary_key = keys.first().cloned();
    let keys_json = serde_json::to_value(&keys).unwrap_or_else(|_| serde_json::json!([]));
    let dispute_id = Uuid::new_v4();

    sqlx::query(
        r#"
        INSERT INTO disputes (
          id, order_id, type, status, amount_cents, reason, reason_label, description,
          proof_object_key, photo_keys, proof_at, proof_expires_at
        ) VALUES (
          $1, $2, $3::dispute_type, 'open', $4, $5, $6, $7,
          $8, $9, NOW(), NOW() + INTERVAL '30 days'
        )
        "#,
    )
    .bind(dispute_id)
    .bind(order_id)
    .bind(&body.kind)
    .bind(amount_cents)
    .bind(&reason)
    .bind(&reason_label)
    .bind(desc)
    .bind(&primary_key)
    .bind(&keys_json)
    .execute(pool.get_ref())
    .await?;

    hub.publish(
        "dispute.updated",
        serde_json::json!({
            "dispute_id": dispute_id,
            "order_id": order_id,
            "type": &body.kind,
            "status": "open",
            "amount_cents": amount_cents,
            "queue_number": order_row.queue_number,
            "customer_name": &order_row.customer_name,
        }),
    )
    .await;

    let push_title = if body.kind == "refund" {
        "Pengajuan Refund Baru"
    } else {
        "Komplain Pelanggan Baru"
    };
    let push_body = if body.kind == "refund" {
        format!(
            "Antrean #{:02} ({}) mengajukan refund Rp{}",
            order_row.queue_number, order_row.customer_name, amount_cents
        )
    } else {
        format!(
            "Antrean #{:02} ({}) — {}",
            order_row.queue_number, order_row.customer_name, reason_label
        )
    };
    push.notify_staff(
        pool.get_ref(),
        push_title,
        &push_body,
        "/owner/disputes",
        &format!("dispute-{dispute_id}"),
    )
    .await;

    Ok(HttpResponse::Created().json(serde_json::json!({
        "id": dispute_id,
        "status": "open",
        "amount_cents": amount_cents,
    })))
}

#[post("/orders/{id}/disputes/{dispute_id}/confirm-received")]
pub async fn confirm_dispute_received(
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<(Uuid, Uuid)>,
) -> Result<HttpResponse, AppError> {
    let (order_id, dispute_id) = path.into_inner();

    let mut tx = pool.begin().await?;
    let res = sqlx::query(
        "UPDATE disputes
         SET status = 'resolved',
             received_at = NOW(),
             resolved_at = NOW(),
             received_auto = FALSE
         WHERE id = $1
           AND order_id = $2
           AND type = 'refund'
           AND status = 'approved'
           AND sent_at IS NOT NULL",
    )
    .bind(dispute_id)
    .bind(order_id)
    .execute(&mut *tx)
    .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::BadRequest(
            "Refund belum dikirim oleh kasir atau sudah dikonfirmasi".into(),
        ));
    }

    reverse_order_commission_tx(&mut tx, order_id).await?;
    tx.commit().await?;

    hub.publish(
        "dispute.updated",
        serde_json::json!({
            "dispute_id": dispute_id,
            "order_id": order_id,
            "status": "resolved",
        }),
    )
    .await;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "status": "resolved",
    })))
}

#[derive(Deserialize)]
pub struct CreateReviewReq {
    pub rating: i32,
    #[serde(default)]
    pub comment: String,
    #[serde(default)]
    pub menu_ratings: Vec<MenuRatingInput>,
}

#[post("/orders/{id}/reviews")]
pub async fn create_review(
    pool: web::Data<PgPool>,
    path: web::Path<Uuid>,
    body: web::Json<CreateReviewReq>,
) -> Result<HttpResponse, AppError> {
    let order_id = path.into_inner();
    if !(1..=5).contains(&body.rating) {
        return Err(AppError::BadRequest("Rating harus antara 1 sampai 5".into()));
    }
    for mr in &body.menu_ratings {
        if !(1..=5).contains(&mr.rating) {
            return Err(AppError::BadRequest("Rating menu harus antara 1 sampai 5".into()));
        }
    }

    let menu_ratings_json =
        serde_json::to_value(&body.menu_ratings).unwrap_or_else(|_| serde_json::json!([]));
    let review_id = Uuid::new_v4();

    sqlx::query(
        "INSERT INTO reviews (id, order_id, rating, comment, menu_ratings, status)
         VALUES ($1, $2, $3, $4, $5, 'pending')
         ON CONFLICT (order_id) DO UPDATE SET
           rating = EXCLUDED.rating,
           comment = EXCLUDED.comment,
           menu_ratings = EXCLUDED.menu_ratings",
    )
    .bind(review_id)
    .bind(order_id)
    .bind(body.rating)
    .bind(body.comment.trim())
    .bind(&menu_ratings_json)
    .execute(pool.get_ref())
    .await?;

    Ok(HttpResponse::Created().json(serde_json::json!({
        "id": review_id,
        "rating": body.rating,
        "status": "pending",
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pos_orders_are_always_exempt_from_commission() {
        assert_eq!(calculate_platform_fee_cents("pos", 1, false), 0);
        assert_eq!(calculate_platform_fee_cents("pos", 5, false), 0);
        assert_eq!(calculate_platform_fee_cents("pos", 8, false), 0);
        assert_eq!(calculate_platform_fee_cents("pos", 3, true), 0);
    }

    #[test]
    fn qr_orders_charge_customer_up_to_free_threshold() {
        assert_eq!(calculate_platform_fee_cents("qr", 1, false), 500);
        assert_eq!(calculate_platform_fee_cents("qr", 5, false), 2500);
        assert_eq!(calculate_platform_fee_cents("qr", 6, false), 0);
        assert_eq!(calculate_platform_fee_cents("qr", 3, true), 0);
    }

    #[test]
    fn owner_net_revenue_excludes_customer_paid_commission() {
        assert_eq!(owner_net_revenue_cents(31_500, 1_500, 0), 30_000);
        assert_eq!(owner_net_revenue_cents(30_000, 0, 0), 30_000);
        assert_eq!(owner_net_revenue_cents(31_500, 1_500, 31_500), 0);
    }

    fn sample_refund_row(
        status: &str,
        payment_status: &str,
        cancel_reason: Option<&str>,
        eta_offset_mins: Option<i64>,
        done_offset_mins: Option<i64>,
        updated_offset_mins: i64,
    ) -> RefundOrderCheckRow {
        let now = Utc::now();
        RefundOrderCheckRow {
            total_cents: 15_500,
            status: status.to_string(),
            payment_status: payment_status.to_string(),
            source: "qr".to_string(),
            queue_number: 1,
            customer_name: "Budi".to_string(),
            cancel_reason: cancel_reason.map(str::to_string),
            eta_at: eta_offset_mins.map(|m| now + Duration::minutes(m)),
            prep_minutes: 15,
            created_at: now - Duration::minutes(30),
            proof_at: Some(now - Duration::minutes(25)),
            done_at: done_offset_mins.map(|m| now + Duration::minutes(m)),
            updated_at: now + Duration::minutes(updated_offset_mins),
            is_scheduled_booking: false,
            scheduled_pickup_at: None,
            booking_ready_at: None,
        }
    }

    #[test]
    fn booking_refund_eligibility_uses_scheduled_pickup_and_booking_ready() {
        let now = Utc::now();
        // Booking ready before scheduled pickup (even if picked up later) is NOT late
        let ready_on_time = RefundOrderCheckRow {
            is_scheduled_booking: true,
            scheduled_pickup_at: Some(now - Duration::minutes(5)),
            booking_ready_at: Some(now - Duration::minutes(10)),
            ..sample_refund_row("done", "paid", None, None, Some(30), 30)
        };
        assert!(evaluate_customer_refund_eligibility(&ready_on_time, 10).is_err());

        // Booking still cooking past scheduled pickup without booking_ready_at IS late
        let cooking_late = RefundOrderCheckRow {
            is_scheduled_booking: true,
            scheduled_pickup_at: Some(now - Duration::minutes(2)),
            booking_ready_at: None,
            ..sample_refund_row("cooking", "paid", None, None, None, 0)
        };
        assert_eq!(
            evaluate_customer_refund_eligibility(&cooking_late, 10).unwrap(),
            CustomerRefundEligibility::LatePrep
        );

        // Booking confirm timeout is exempt (store verifies later before pickup)
        let booking_timeout = RefundOrderCheckRow {
            is_scheduled_booking: true,
            scheduled_pickup_at: Some(now + Duration::hours(3)),
            booking_ready_at: None,
            ..sample_refund_row(
                "cancelled",
                "claimed",
                Some("Melewati batas waktu konfirmasi"),
                None,
                None,
                0,
            )
        };
        assert!(evaluate_customer_refund_eligibility(&booking_timeout, 10).is_err());
    }

    #[test]
    fn refund_eligibility_allows_confirm_timeout_and_late_only() {
        let timeout_row = sample_refund_row(
            "cancelled",
            "claimed",
            Some("Melewati batas waktu konfirmasi pembayaran kasir (10 menit)"),
            None,
            None,
            0,
        );
        assert_eq!(
            evaluate_customer_refund_eligibility(&timeout_row, 10).unwrap(),
            CustomerRefundEligibility::ConfirmTimeout
        );

        let pending_timeout_row = sample_refund_row("waiting", "claimed", None, None, None, 0);
        assert_eq!(
            evaluate_customer_refund_eligibility(&pending_timeout_row, 10).unwrap(),
            CustomerRefundEligibility::ConfirmTimeout
        );

        let unpaid_row = sample_refund_row(
            "cancelled",
            "unpaid",
            Some("Melewati batas waktu pembayaran"),
            None,
            None,
            0,
        );
        assert!(evaluate_customer_refund_eligibility(&unpaid_row, 10).is_err());

        let rejected_row = sample_refund_row(
            "cancelled",
            "rejected",
            Some("Bukti palsu"),
            None,
            None,
            0,
        );
        assert!(evaluate_customer_refund_eligibility(&rejected_row, 10).is_err());

        let cooking_on_time = sample_refund_row("cooking", "paid", None, Some(5), None, 0);
        assert!(evaluate_customer_refund_eligibility(&cooking_on_time, 10).is_err());

        let cooking_late = sample_refund_row("cooking", "paid", None, Some(-2), None, 0);
        assert_eq!(
            evaluate_customer_refund_eligibility(&cooking_late, 10).unwrap(),
            CustomerRefundEligibility::LatePrep
        );

        // Finished on time (`done_at < eta_at`), even though `updated_at` was bumped later
        let done_on_time = sample_refund_row("done", "paid", None, Some(5), Some(1), 20);
        assert!(evaluate_customer_refund_eligibility(&done_on_time, 10).is_err());

        let done_late = sample_refund_row("done", "paid", None, Some(5), Some(10), 10);
        assert_eq!(
            evaluate_customer_refund_eligibility(&done_late, 10).unwrap(),
            CustomerRefundEligibility::LatePrep
        );
    }
}

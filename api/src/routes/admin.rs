use crate::error::AppError;
use crate::routes::orders::{
    build_order_dto, build_order_dtos_batch, calculate_platform_fee_cents, insert_order_tx,
    is_store_open_tx, owner_net_revenue_cents, restore_order_stock_tx, OrderDto, OrderLineInput,
    UploadUrlReq,
};
use crate::routes::public::{BusinessHourDto, CategoryRef};
use crate::services::auth::AuthUser;
use crate::services::cron::reverse_order_commission_tx;
use crate::services::push::PushService;
use crate::services::r2::{R2Service, UploadContext};
use crate::services::redis_ws::RealtimeHub;
use crate::services::suspend::{
    apply_browser_suspend_tx, extract_browser_id, record_proof_rejection_tx, ProofRejectionOutcome,
};
use actix_web::{delete, get, patch, post, put, web, HttpRequest, HttpResponse};
use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveTime, Timelike, Utc};
use rust_xlsxwriter::{Color, Format, FormatAlign, FormatBorder, Workbook};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, QueryBuilder};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

// ============================================================
// CONFIG & HOURS
// ============================================================

#[derive(Serialize)]
pub struct AdminConfigDto {
    pub id: Uuid,
    pub store_name: String,
    pub location: String,
    pub wa_number: String,
    pub qris_static: String,
    pub qris_nmid: String,
    pub qris_image_key: Option<String>,
    pub qris_image_url: Option<String>,
    pub open_mode: String,
    pub busy_mode: bool,
    pub closed_note: String,
    pub pay_window_minutes: i32,
    pub confirm_window_minutes: i32,
    pub prep_minutes: i32,
    pub receipt_footer: String,
    pub sound_order: bool,
    pub sound_proof: bool,
    pub profit_mode: String,
    pub booking_cancel_cutoff_hours: i32,
    pub business_hours: Vec<BusinessHourDto>,
}

#[get("/config")]
pub async fn get_config(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    #[derive(sqlx::FromRow)]
    struct CfgRow {
        id: Uuid,
        store_name: String,
        location: String,
        wa_number: String,
        qris_static: String,
        qris_nmid: String,
        qris_image_key: Option<String>,
        open_mode: String,
        busy_mode: bool,
        closed_note: String,
        pay_window_minutes: i32,
        confirm_window_minutes: i32,
        prep_minutes: i32,
        receipt_footer: String,
        sound_order: bool,
        sound_proof: bool,
        profit_mode: String,
        booking_cancel_cutoff_hours: i32,
    }

    let cfg = sqlx::query_as::<_, CfgRow>(
        "SELECT id, store_name, location, wa_number, qris_static, qris_nmid, qris_image_key,
                open_mode, busy_mode, closed_note, pay_window_minutes, confirm_window_minutes, prep_minutes, receipt_footer, sound_order, sound_proof,
                profit_mode, booking_cancel_cutoff_hours
         FROM store_config LIMIT 1",
    )
    .fetch_one(pool.get_ref())
    .await?;

    let hours_rows = sqlx::query_as::<_, (i32, bool, Option<NaiveTime>, Option<NaiveTime>)>(
        "SELECT day_of_week, is_closed, open_time, close_time FROM business_hours ORDER BY day_of_week",
    )
    .fetch_all(pool.get_ref())
    .await?;

    let business_hours = hours_rows
        .into_iter()
        .map(|(day, closed, open, close)| BusinessHourDto {
            day_of_week: day,
            is_closed: closed,
            open_time: open.map(|t| t.format("%H:%M").to_string()),
            close_time: close.map(|t| t.format("%H:%M").to_string()),
        })
        .collect();

    let qris_image_url = match cfg.qris_image_key.as_deref() {
        Some(key) if !key.is_empty() => r2.public_asset_url(key).await,
        _ => None,
    };

    Ok(HttpResponse::Ok().json(AdminConfigDto {
        id: cfg.id,
        store_name: cfg.store_name,
        location: cfg.location,
        wa_number: cfg.wa_number,
        qris_static: cfg.qris_static,
        qris_nmid: cfg.qris_nmid,
        qris_image_key: cfg.qris_image_key,
        qris_image_url,
        open_mode: cfg.open_mode,
        busy_mode: cfg.busy_mode,
        closed_note: cfg.closed_note,
        pay_window_minutes: cfg.pay_window_minutes,
        confirm_window_minutes: cfg.confirm_window_minutes,
        prep_minutes: cfg.prep_minutes,
        receipt_footer: cfg.receipt_footer,
        sound_order: cfg.sound_order,
        sound_proof: cfg.sound_proof,
        profit_mode: cfg.profit_mode,
        booking_cancel_cutoff_hours: cfg.booking_cancel_cutoff_hours,
        business_hours,
    }))
}

#[derive(Deserialize)]
pub struct UpdateConfigReq {
    pub store_name: Option<String>,
    pub location: Option<String>,
    pub wa_number: Option<String>,
    pub qris_static: Option<String>,
    pub qris_nmid: Option<String>,
    pub qris_image_key: Option<String>,
    pub open_mode: Option<String>,
    pub busy_mode: Option<bool>,
    pub closed_note: Option<String>,
    pub pay_window_minutes: Option<i32>,
    pub confirm_window_minutes: Option<i32>,
    pub prep_minutes: Option<i32>,
    pub receipt_footer: Option<String>,
    pub sound_order: Option<bool>,
    pub sound_proof: Option<bool>,
    pub profit_mode: Option<String>,
    pub booking_cancel_cutoff_hours: Option<i32>,
}

#[patch("/config")]
pub async fn update_config(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<UpdateConfigReq>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    // Allow kasir/owner to toggle open_mode and sound preferences, restrict store profile edits to owner
    let has_owner_fields = body.store_name.is_some()
        || body.location.is_some()
        || body.wa_number.is_some()
        || body.qris_static.is_some()
        || body.qris_nmid.is_some()
        || body.qris_image_key.is_some()
        || body.pay_window_minutes.is_some()
        || body.confirm_window_minutes.is_some()
        || body.prep_minutes.is_some()
        || body.receipt_footer.is_some()
        || body.closed_note.is_some()
        || body.profit_mode.is_some()
        || body.booking_cancel_cutoff_hours.is_some();
    if has_owner_fields {
        user.require_owner()?;
    }

    if let Some(cutoff) = body.booking_cancel_cutoff_hours {
        if !(1..=12).contains(&cutoff) {
            return Err(AppError::BadRequest(
                "Batas batal booking harus antara 1 sampai 12 jam".into(),
            ));
        }
    }

    if let Some(ref mode) = body.open_mode {
        if !matches!(mode.as_str(), "auto" | "open" | "closed") {
            return Err(AppError::BadRequest("open_mode harus auto, open, atau closed".into()));
        }
    }

    if let Some(ref pm) = body.profit_mode {
        if !matches!(pm.as_str(), "COGS" | "DAILY_PURCHASE") {
            return Err(AppError::BadRequest("profit_mode harus COGS atau DAILY_PURCHASE".into()));
        }
    }

    if let Some(ref qris_str) = body.qris_static {
        let trimmed = qris_str.trim();
        if !trimmed.is_empty() {
            if let Err(errs) = qris::validate_qris(trimmed) {
                return Err(AppError::Unprocessable(
                    format!("QRIS statis tidak valid: {}", errs.join("; ")),
                    "INVALID_QRIS",
                ));
            }
        }
    }
    if let Some(pw) = body.pay_window_minutes {
        if !(1..=60).contains(&pw) {
            return Err(AppError::BadRequest(
                "Waktu bayar harus antara 1 sampai 60 menit".into(),
            ));
        }
    }
    if let Some(cw) = body.confirm_window_minutes {
        if !(1..=60).contains(&cw) {
            return Err(AppError::BadRequest(
                "Batas waktu konfirmasi harus antara 1 sampai 60 menit".into(),
            ));
        }
    }
    if let Some(pm) = body.prep_minutes {
        if !(1..=120).contains(&pm) {
            return Err(AppError::BadRequest(
                "Estimasi masak harus antara 1 sampai 120 menit".into(),
            ));
        }
    }
    if let Some(ref key) = body.qris_image_key {
        let trimmed = key.trim();
        if !trimmed.is_empty() && !r2.matches_prefix(trimmed, "qris/") {
            return Err(AppError::BadRequest("object_key QRIS tidak valid".into()));
        }
    }

    let mut tx = pool.begin().await?;

    let (cfg_id, cur_open_mode, cur_profit_mode): (Uuid, String, String) = sqlx::query_as(
        "SELECT id, open_mode, profit_mode FROM store_config LIMIT 1 FOR UPDATE",
    )
    .fetch_one(&mut *tx)
    .await?;

    if let Some(ref next_pm) = body.profit_mode {
        if next_pm != &cur_profit_mode {
            let effective_open_mode = body.open_mode.as_deref().unwrap_or(&cur_open_mode);
            if is_store_open_tx(&mut tx, effective_open_mode).await? {
                return Err(AppError::Unprocessable(
                    "Mode perhitungan laba hanya dapat diubah saat kedai tutup atau di luar jam operasional."
                        .into(),
                    "STORE_OPEN_FOR_PROFIT_MODE",
                ));
            }
        }
    }

    sqlx::query(
        r#"
        UPDATE store_config SET
            store_name         = COALESCE($2, store_name),
            location           = COALESCE($3, location),
            wa_number          = COALESCE($4, wa_number),
            qris_static        = COALESCE($5, qris_static),
            qris_nmid          = COALESCE($6, qris_nmid),
            open_mode          = COALESCE($7, open_mode),
            closed_note        = COALESCE($8, closed_note),
            pay_window_minutes = COALESCE($9, pay_window_minutes),
            prep_minutes       = COALESCE($10, prep_minutes),
            receipt_footer     = COALESCE($11, receipt_footer),
            sound_order        = COALESCE($12, sound_order),
            sound_proof        = COALESCE($13, sound_proof),
            profit_mode                 = COALESCE($14, profit_mode),
            busy_mode                   = COALESCE($15, busy_mode),
            confirm_window_minutes      = COALESCE($16, confirm_window_minutes),
            booking_cancel_cutoff_hours = COALESCE($17, booking_cancel_cutoff_hours)
        WHERE id = $1
        "#,
    )
    .bind(cfg_id)
    .bind(body.store_name.as_deref().map(str::trim))
    .bind(body.location.as_deref().map(str::trim))
    .bind(body.wa_number.as_deref().map(str::trim))
    .bind(body.qris_static.as_deref().map(str::trim))
    .bind(body.qris_nmid.as_deref().map(str::trim))
    .bind(body.open_mode.as_deref())
    .bind(body.closed_note.as_deref().map(str::trim))
    .bind(body.pay_window_minutes)
    .bind(body.prep_minutes)
    .bind(body.receipt_footer.as_deref().map(str::trim))
    .bind(body.sound_order)
    .bind(body.sound_proof)
    .bind(body.profit_mode.as_deref())
    .bind(body.busy_mode)
    .bind(body.confirm_window_minutes)
    .bind(body.booking_cancel_cutoff_hours)
    .execute(&mut *tx)
    .await?;

    if let Some(ref key) = body.qris_image_key {
        let trimmed = key.trim();
        let next_key: Option<&str> = if trimmed.is_empty() { None } else { Some(trimmed) };
        sqlx::query("UPDATE store_config SET qris_image_key = $2 WHERE id = $1")
            .bind(cfg_id)
            .bind(next_key)
            .execute(&mut *tx)
            .await?;
    }

    tx.commit().await?;
    hub.publish("store.config_updated", serde_json::json!({})).await;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[post("/config/qris/upload-url")]
pub async fn request_qris_upload_url(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    body: web::Json<UploadUrlReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;

    let cfg_id: Uuid = sqlx::query_scalar("SELECT id FROM store_config LIMIT 1")
        .fetch_one(pool.get_ref())
        .await?;

    let presigned = r2
        .presign_put(
            UploadContext::StoreQris(cfg_id),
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
pub struct BusinessHourInput {
    pub day_of_week: i32,
    pub is_closed: bool,
    pub open_time: Option<String>,
    pub close_time: Option<String>,
}

#[derive(Deserialize)]
pub struct UpdateHoursReq {
    pub business_hours: Vec<BusinessHourInput>,
}

#[put("/config/hours")]
pub async fn update_business_hours(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<UpdateHoursReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;

    if body.business_hours.is_empty() {
        return Err(AppError::BadRequest("business_hours tidak boleh kosong".into()));
    }

    let mut tx = pool.begin().await?;

    for row in &body.business_hours {
        if !(0..=6).contains(&row.day_of_week) {
            return Err(AppError::BadRequest("day_of_week harus 0..6".into()));
        }
        let (open_t, close_t) = if row.is_closed {
            (None, None)
        } else {
            let open_str = row
                .open_time
                .as_deref()
                .ok_or_else(|| AppError::BadRequest("open_time wajib diisi jika buka".into()))?;
            let close_str = row
                .close_time
                .as_deref()
                .ok_or_else(|| AppError::BadRequest("close_time wajib diisi jika buka".into()))?;
            let o = NaiveTime::parse_from_str(open_str.trim(), "%H:%M")
                .map_err(|_| AppError::BadRequest("Format open_time harus HH:MM".into()))?;
            let c = NaiveTime::parse_from_str(close_str.trim(), "%H:%M")
                .map_err(|_| AppError::BadRequest("Format close_time harus HH:MM".into()))?;
            (Some(o), Some(c))
        };

        sqlx::query(
            r#"
            INSERT INTO business_hours (day_of_week, is_closed, open_time, close_time)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (day_of_week) DO UPDATE SET
              is_closed = EXCLUDED.is_closed,
              open_time = EXCLUDED.open_time,
              close_time = EXCLUDED.close_time
            "#,
        )
        .bind(row.day_of_week)
        .bind(row.is_closed)
        .bind(open_t)
        .bind(close_t)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    hub.publish("store.config_updated", serde_json::json!({})).await;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

// ============================================================
// POS & ADMIN ORDERS
// ============================================================

#[derive(Deserialize)]
pub struct CreatePosOrderReq {
    pub customer_name: String,
    #[serde(default)]
    pub table_id: String,
    pub fulfillment: String,
    #[serde(default)]
    pub note: String,
    pub lines: Vec<OrderLineInput>,
    #[serde(default = "default_cash")]
    pub pay_method: String, // "cash" | "qris"
    pub cash_received_cents: Option<i32>,
}

fn default_cash() -> String {
    "cash".to_string()
}

#[post("/pos/orders")]
pub async fn create_pos_order(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<CreatePosOrderReq>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    if !matches!(body.pay_method.as_str(), "cash" | "qris") {
        return Err(AppError::BadRequest("Metode bayar POS harus cash atau qris".into()));
    }

    let (order_id, queue_number, ref_code, total_cents, _, _, stock_changed) = insert_order_tx(
        pool.get_ref(),
        &body.customer_name,
        &body.table_id,
        &body.fulfillment,
        &body.note,
        &body.lines,
        &body.pay_method,
        "pos",
        body.cash_received_cents,
        Some(user.id),
        None,
        None,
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
            "source": "pos",
            "payment_status": "paid",
        }),
    )
    .await;

    if stock_changed {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Created().json(dto))
}

#[derive(Deserialize)]
pub struct AdminOrdersQuery {
    pub status: Option<String>,
    pub payment_status: Option<String>,
    pub source: Option<String>,
    pub date_from: Option<String>,
    pub date_to: Option<String>,
    pub q: Option<String>,
    pub booking: Option<String>,
    pub page: Option<i64>,
    pub per_page: Option<i64>,
}

#[derive(Serialize)]
pub struct AdminOrderDto {
    #[serde(flatten)]
    pub order: OrderDto,
    pub hpp_cents: i32,
    pub profit_cents: i32,
    pub refund_amount_cents: i32,
    pub eta_adjusted: bool,
}

#[derive(Serialize)]
pub struct AdminOrdersSummaryDto {
    pub done_count: i64,
    pub cancelled_count: i64,
    pub revenue_cents: i64,
    pub cogs_cost_cents: i64,
    pub daily_purchase_cost_cents: i64,
    pub total_cost_cents: i64,
    pub profit_cents: i64,
    pub sim_fee_cents: i64,
    pub cogs_orders_count: i64,
    pub daily_purchase_orders_count: i64,
    pub is_filtered_subset: bool,
}

fn parse_order_filters(
    query: &AdminOrdersQuery,
) -> Result<(Option<Vec<String>>, Option<Vec<String>>, Option<NaiveDate>, Option<NaiveDate>), AppError>
{
    let status_list: Option<Vec<String>> = query.status.as_ref().map(|s| {
        s.split(',')
            .map(|v| v.trim().to_string())
            .filter(|v| matches!(v.as_str(), "waiting" | "cooking" | "done" | "cancelled"))
            .collect()
    });
    let payment_list: Option<Vec<String>> = query.payment_status.as_ref().map(|s| {
        s.split(',')
            .map(|v| v.trim().to_string())
            .filter(|v| matches!(v.as_str(), "unpaid" | "claimed" | "paid" | "rejected"))
            .collect()
    });
    let date_from = query
        .date_from
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d"))
        .transpose()
        .map_err(|_| AppError::BadRequest("Format date_from harus YYYY-MM-DD".into()))?;
    let date_to = query
        .date_to
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d"))
        .transpose()
        .map_err(|_| AppError::BadRequest("Format date_to harus YYYY-MM-DD".into()))?;
    Ok((status_list, payment_list, date_from, date_to))
}

fn push_order_filters<'a>(
    qb: &mut QueryBuilder<'a, sqlx::Postgres>,
    status_list: &Option<Vec<String>>,
    payment_list: &Option<Vec<String>>,
    source: &Option<String>,
    date_from: Option<NaiveDate>,
    date_to: Option<NaiveDate>,
    q: &Option<String>,
    booking: &Option<String>,
) {
    if let Some(ref statuses) = status_list {
        if !statuses.is_empty() {
            qb.push(" AND o.status::text = ANY(");
            qb.push_bind(statuses.clone());
            qb.push(")");
        }
    }
    if let Some(ref payments) = payment_list {
        if !payments.is_empty() {
            qb.push(" AND o.payment_status::text = ANY(");
            qb.push_bind(payments.clone());
            qb.push(")");
        }
    }
    if let Some(ref src) = source {
        if matches!(src.as_str(), "qr" | "pos") {
            qb.push(" AND o.source::text = ");
            qb.push_bind(src.clone());
        }
    }
    if let Some(df) = date_from {
        qb.push(" AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date >= ");
        qb.push_bind(df);
    }
    if let Some(dt) = date_to {
        qb.push(" AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date <= ");
        qb.push_bind(dt);
    }
    if let Some(ref q_raw) = q {
        let trimmed = q_raw.trim();
        if !trimmed.is_empty() {
            let pat = format!("%{trimmed}%");
            let num_q = trimmed.trim_start_matches('#');
            qb.push(" AND (o.customer_name ILIKE ");
            qb.push_bind(pat.clone());
            qb.push(" OR o.ref ILIKE ");
            qb.push_bind(pat);
            if !num_q.is_empty() && num_q.chars().all(|c| c.is_ascii_digit()) {
                let q_num_pat = format!("%{num_q}%");
                qb.push(" OR LPAD(o.queue_number::text, 2, '0') ILIKE ");
                qb.push_bind(q_num_pat);
            }
            qb.push(")");
        }
    }
    match booking.as_deref() {
        Some("only") => {
            qb.push(" AND o.is_scheduled_booking = TRUE");
        }
        Some("exclude") => {
            qb.push(" AND o.is_scheduled_booking = FALSE");
        }
        _ => {}
    }
}

async fn compute_daily_purchase_total(
    pool: &PgPool,
    date_from: Option<NaiveDate>,
    date_to: Option<NaiveDate>,
) -> Result<i64, AppError> {
    let mut qb = QueryBuilder::new(
        "SELECT COALESCE(SUM(total_cost_cents), 0)::bigint FROM daily_purchase_logs WHERE 1=1",
    );
    if let Some(df) = date_from {
        qb.push(" AND purchase_date >= ");
        qb.push_bind(df);
    }
    if let Some(dt) = date_to {
        qb.push(" AND purchase_date <= ");
        qb.push_bind(dt);
    }
    let sum: i64 = qb.build_query_scalar().fetch_one(pool).await?;
    Ok(sum)
}

#[get("/admin/orders")]
pub async fn list_admin_orders(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    query: web::Query<AdminOrdersQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    let page = query.page.unwrap_or(1).max(1);
    let per_page = query.per_page.unwrap_or(20).clamp(1, 200);
    let offset = (page - 1) * per_page;

    let (status_list, payment_list, date_from, date_to) = parse_order_filters(&query)?;

    let mut count_qb = QueryBuilder::new("SELECT COUNT(*)::bigint FROM orders o WHERE 1=1");
    let mut summary_qb = QueryBuilder::new(
        r#"
        SELECT
            COUNT(*) FILTER (WHERE o.status = 'done')::bigint AS done_count,
            COUNT(*) FILTER (WHERE o.status = 'cancelled')::bigint AS cancelled_count,
            COALESCE(SUM(CASE WHEN o.refund_amount_cents > 0 THEN o.total_cents - o.refund_amount_cents ELSE o.total_cents - o.platform_fee_cents END) FILTER (WHERE o.status = 'done'), 0)::bigint AS revenue_cents,
            COALESCE(SUM(ol_agg.hpp) FILTER (WHERE o.status = 'done' AND o.profit_mode = 'COGS'), 0)::bigint AS cogs_cost_cents,
            COALESCE(SUM(CASE WHEN o.status = 'done' AND o.refund_amount_cents = 0 AND o.source = 'qr' THEN (CASE WHEN ol_agg.qty > 5 THEN 0 ELSE ol_agg.qty * 500 END) ELSE 0 END), 0)::bigint AS sim_fee_cents,
            COUNT(*) FILTER (WHERE o.status = 'done' AND o.profit_mode = 'COGS')::bigint AS cogs_orders_count,
            COUNT(*) FILTER (WHERE o.status = 'done' AND o.profit_mode = 'DAILY_PURCHASE')::bigint AS daily_purchase_orders_count
        FROM orders o
        LEFT JOIN LATERAL (
            SELECT COALESCE(SUM(ol.hpp_cents * ol.qty), 0)::bigint AS hpp,
                   COALESCE(SUM(ol.qty), 0)::bigint AS qty
            FROM order_lines ol WHERE ol.order_id = o.id
        ) ol_agg ON TRUE
        WHERE 1=1
        "#,
    );
    let mut data_qb = QueryBuilder::new(
        "SELECT o.id, o.refund_amount_cents, o.eta_adjusted,
                COALESCE((SELECT SUM(ol.hpp_cents * ol.qty)::int FROM order_lines ol WHERE ol.order_id = o.id), 0)
         FROM orders o WHERE 1=1",
    );

    push_order_filters(&mut count_qb, &status_list, &payment_list, &query.source, date_from, date_to, &query.q, &query.booking);
    push_order_filters(&mut summary_qb, &status_list, &payment_list, &query.source, date_from, date_to, &query.q, &query.booking);
    push_order_filters(&mut data_qb, &status_list, &payment_list, &query.source, date_from, date_to, &query.q, &query.booking);

    let total: i64 = count_qb.build_query_scalar().fetch_one(pool.get_ref()).await?;

    #[derive(sqlx::FromRow)]
    struct SummaryRow {
        done_count: i64,
        cancelled_count: i64,
        revenue_cents: i64,
        cogs_cost_cents: i64,
        sim_fee_cents: i64,
        cogs_orders_count: i64,
        daily_purchase_orders_count: i64,
    }
    let srow: SummaryRow = summary_qb.build_query_as().fetch_one(pool.get_ref()).await?;

    let is_filtered_subset = query.q.as_deref().is_some_and(|s| !s.trim().is_empty())
        || query.source.as_deref().is_some_and(|s| matches!(s, "qr" | "pos"))
        || status_list
            .as_ref()
            .is_some_and(|st| !st.is_empty() && !st.iter().any(|x| x == "done"));

    let daily_purchase_cost_cents = if is_filtered_subset {
        0
    } else {
        compute_daily_purchase_total(pool.get_ref(), date_from, date_to).await?
    };
    let total_cost_cents = srow.cogs_cost_cents + daily_purchase_cost_cents;
    let profit_cents = srow.revenue_cents - total_cost_cents;

    data_qb.push(" ORDER BY o.created_at DESC LIMIT ");
    data_qb.push_bind(per_page);
    data_qb.push(" OFFSET ");
    data_qb.push_bind(offset);

    let rows: Vec<(Uuid, i32, bool, i32)> = data_qb.build_query_as().fetch_all(pool.get_ref()).await?;

    let order_ids: Vec<Uuid> = rows.iter().map(|r| r.0).collect();
    let order_dtos = build_order_dtos_batch(pool.get_ref(), Some(&r2), &order_ids).await?;
    let mut meta_map: HashMap<Uuid, (i32, bool, i32)> = rows
        .into_iter()
        .map(|(id, refund_amount_cents, eta_adjusted, hpp_cents)| {
            (id, (refund_amount_cents, eta_adjusted, hpp_cents))
        })
        .collect();

    let mut items = Vec::with_capacity(order_dtos.len());
    for order in order_dtos {
        let Some((refund_amount_cents, eta_adjusted, hpp_cents)) = meta_map.remove(&order.id) else {
            continue;
        };
        let profit_cents =
            owner_net_revenue_cents(order.total_cents, order.platform_fee_cents, refund_amount_cents)
                - hpp_cents;
        items.push(AdminOrderDto {
            order,
            hpp_cents,
            profit_cents,
            refund_amount_cents,
            eta_adjusted,
        });
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "items": items,
        "total": total,
        "page": page,
        "per_page": per_page,
        "summary": AdminOrdersSummaryDto {
            done_count: srow.done_count,
            cancelled_count: srow.cancelled_count,
            revenue_cents: srow.revenue_cents,
            cogs_cost_cents: srow.cogs_cost_cents,
            daily_purchase_cost_cents,
            total_cost_cents,
            profit_cents,
            sim_fee_cents: srow.sim_fee_cents,
            cogs_orders_count: srow.cogs_orders_count,
            daily_purchase_orders_count: srow.daily_purchase_orders_count,
            is_filtered_subset,
        }
    })))
}

#[get("/admin/orders/export")]
pub async fn export_admin_orders_xlsx(
    user: AuthUser,
    pool: web::Data<PgPool>,
    query: web::Query<AdminOrdersQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    let (status_list, payment_list, date_from, date_to) = parse_order_filters(&query)?;
    let (store_name, profit_mode): (String, String) =
        sqlx::query_as("SELECT store_name, profit_mode FROM store_config LIMIT 1")
            .fetch_one(pool.get_ref())
            .await?;
    let is_trial: bool = sqlx::query_scalar("SELECT is_trial FROM platform_config LIMIT 1")
        .fetch_one(pool.get_ref())
        .await?;

    let mut data_qb = QueryBuilder::new(
        r#"
        SELECT
            o.id, o.queue_number, o.ref, o.customer_name, o.table_id,
            o.fulfillment::text AS fulfillment, o.note, o.total_cents, o.platform_fee_cents,
            o.refund_amount_cents, o.status::text AS status, o.pay_method::text AS pay_method,
            o.source::text AS source, o.profit_mode, o.cancel_reason,
            (o.created_at AT TIME ZONE 'Asia/Jakarta') AS created_wib,
            COALESCE(ol_agg.hpp, 0)::int AS hpp_cents,
            COALESCE(ol_agg.qty, 0)::int AS total_qty
        FROM orders o
        LEFT JOIN LATERAL (
            SELECT COALESCE(SUM(ol.hpp_cents * ol.qty), 0)::bigint AS hpp,
                   COALESCE(SUM(ol.qty), 0)::bigint AS qty
            FROM order_lines ol WHERE ol.order_id = o.id
        ) ol_agg ON TRUE
        WHERE 1=1
        "#,
    );
    push_order_filters(&mut data_qb, &status_list, &payment_list, &query.source, date_from, date_to, &query.q, &query.booking);
    data_qb.push(" ORDER BY o.created_at DESC LIMIT 5000");

    #[derive(sqlx::FromRow)]
    struct ExportOrderRow {
        id: Uuid,
        queue_number: i32,
        #[sqlx(rename = "ref")]
        ref_code: String,
        customer_name: String,
        table_id: String,
        fulfillment: String,
        note: String,
        total_cents: i32,
        platform_fee_cents: i32,
        refund_amount_cents: i32,
        status: String,
        pay_method: String,
        source: String,
        profit_mode: String,
        cancel_reason: Option<String>,
        created_wib: chrono::NaiveDateTime,
        hpp_cents: i32,
        total_qty: i32,
    }

    let order_rows: Vec<ExportOrderRow> = data_qb.build_query_as().fetch_all(pool.get_ref()).await?;

    let order_ids: Vec<Uuid> = order_rows.iter().map(|r| r.id).collect();
    let mut items_map: HashMap<Uuid, Vec<String>> = HashMap::new();
    if !order_ids.is_empty() {
        let line_rows = sqlx::query_as::<_, (Uuid, Uuid, String, i32)>(
            "SELECT id, order_id, name, qty FROM order_lines WHERE order_id = ANY($1) ORDER BY created_at",
        )
        .bind(&order_ids)
        .fetch_all(pool.get_ref())
        .await?;

        let line_ids: Vec<Uuid> = line_rows.iter().map(|l| l.0).collect();
        let mut addon_map: HashMap<Uuid, Vec<String>> = HashMap::new();
        if !line_ids.is_empty() {
            let addon_rows = sqlx::query_as::<_, (Uuid, String)>(
                "SELECT order_line_id, addon_name FROM order_line_addons WHERE order_line_id = ANY($1)",
            )
            .bind(&line_ids)
            .fetch_all(pool.get_ref())
            .await?;
            for (lid, aname) in addon_rows {
                addon_map.entry(lid).or_default().push(aname);
            }
        }

        for (lid, oid, name, qty) in line_rows {
            let addons = addon_map.remove(&lid).unwrap_or_default();
            let text = if addons.is_empty() {
                format!("{qty}x {name}")
            } else {
                format!("{qty}x {name} (+{})", addons.join(", "))
            };
            items_map.entry(oid).or_default().push(text);
        }
    }

    let is_filtered_subset = query.q.as_deref().is_some_and(|s| !s.trim().is_empty())
        || query.source.as_deref().is_some_and(|s| matches!(s, "qr" | "pos"))
        || status_list
            .as_ref()
            .is_some_and(|st| !st.is_empty() && !st.iter().any(|x| x == "done"));

    #[derive(sqlx::FromRow)]
    struct DailyPurchaseExportRow {
        purchase_date: NaiveDate,
        total_cost_cents: i32,
        notes: String,
        created_wib: chrono::NaiveDateTime,
        username: Option<String>,
    }

    let mut dp_qb = QueryBuilder::new(
        r#"
        SELECT d.purchase_date, d.total_cost_cents, d.notes,
               (d.created_at AT TIME ZONE 'Asia/Jakarta') AS created_wib,
               u.username
        FROM daily_purchase_logs d
        LEFT JOIN users u ON u.id = d.created_by
        WHERE 1=1
        "#,
    );
    if let Some(df) = date_from {
        dp_qb.push(" AND d.purchase_date >= ");
        dp_qb.push_bind(df);
    }
    if let Some(dt) = date_to {
        dp_qb.push(" AND d.purchase_date <= ");
        dp_qb.push_bind(dt);
    }
    dp_qb.push(" ORDER BY d.purchase_date DESC, d.created_at DESC");

    let dp_rows: Vec<DailyPurchaseExportRow> = if is_filtered_subset {
        Vec::new()
    } else {
        dp_qb.build_query_as().fetch_all(pool.get_ref()).await?
    };

    // Build Excel Workbook
    let mut wb = Workbook::new();

    let title_fmt = Format::new()
        .set_bold()
        .set_font_size(14)
        .set_font_color(Color::RGB(0x450A0A));
    let subtitle_fmt = Format::new()
        .set_font_size(10)
        .set_font_color(Color::RGB(0x475569));
    let header_fmt = Format::new()
        .set_bold()
        .set_font_size(10)
        .set_font_color(Color::White)
        .set_background_color(Color::RGB(0xAB0000))
        .set_border(FormatBorder::Thin)
        .set_align(FormatAlign::Center);
    let label_bold_fmt = Format::new()
        .set_bold()
        .set_border(FormatBorder::Thin)
        .set_background_color(Color::RGB(0xFEF2F2));
    let text_fmt = Format::new().set_border(FormatBorder::Thin);
    let wrap_fmt = Format::new().set_border(FormatBorder::Thin).set_text_wrap();
    let center_fmt = Format::new()
        .set_border(FormatBorder::Thin)
        .set_align(FormatAlign::Center);
    let rp_fmt = Format::new()
        .set_border(FormatBorder::Thin)
        .set_num_format("#,##0");
    let rp_bold_fmt = Format::new()
        .set_bold()
        .set_border(FormatBorder::Thin)
        .set_background_color(Color::RGB(0xFEF2F2))
        .set_num_format("#,##0");
    let profit_fmt = Format::new()
        .set_bold()
        .set_font_color(Color::RGB(0x15803D))
        .set_border(FormatBorder::Thin)
        .set_background_color(Color::RGB(0xDCFCE7))
        .set_num_format("#,##0");
    let int_fmt = Format::new()
        .set_border(FormatBorder::Thin)
        .set_align(FormatAlign::Center)
        .set_num_format("#,##0");
    let total_label_fmt = Format::new()
        .set_bold()
        .set_border(FormatBorder::Thin)
        .set_background_color(Color::RGB(0xF1F5F9));
    let total_rp_fmt = Format::new()
        .set_bold()
        .set_border(FormatBorder::Thin)
        .set_background_color(Color::RGB(0xF1F5F9))
        .set_num_format("#,##0");

    // Aggregate metrics and per-day summary
    #[derive(Default)]
    struct DayAgg {
        done_count: i64,
        cancel_count: i64,
        cogs_orders: i64,
        dp_orders: i64,
        revenue: i64,
        cogs_hpp: i64,
        dp_cost: i64,
        fee: i64,
    }
    let mut day_map: BTreeMap<NaiveDate, DayAgg> = BTreeMap::new();

    let mut done_count: i64 = 0;
    let mut cancel_count: i64 = 0;
    let mut total_rev: i64 = 0;
    let mut cogs_rev: i64 = 0;
    let mut cogs_hpp: i64 = 0;
    let mut dp_rev: i64 = 0;
    let mut total_fee: i64 = 0;

    for r in &order_rows {
        let dt = r.created_wib.date();
        let entry = day_map.entry(dt).or_default();
        if r.status == "done" && r.refund_amount_cents == 0 {
            let net_rev = owner_net_revenue_cents(
                r.total_cents,
                r.platform_fee_cents,
                r.refund_amount_cents,
            ) as i64;
            let fee = calculate_platform_fee_cents(&r.source, r.total_qty, false) as i64;
            done_count += 1;
            total_rev += net_rev;
            total_fee += fee;
            entry.done_count += 1;
            entry.revenue += net_rev;
            entry.fee += fee;
            if r.profit_mode == "DAILY_PURCHASE" {
                dp_rev += net_rev;
                entry.dp_orders += 1;
            } else {
                cogs_rev += net_rev;
                cogs_hpp += r.hpp_cents as i64;
                entry.cogs_orders += 1;
                entry.cogs_hpp += r.hpp_cents as i64;
            }
        } else {
            cancel_count += 1;
            entry.cancel_count += 1;
        }
    }

    let mut total_dp_cost: i64 = 0;
    for d in &dp_rows {
        total_dp_cost += d.total_cost_cents as i64;
        day_map.entry(d.purchase_date).or_default().dp_cost += d.total_cost_cents as i64;
    }

    let now_wib_str = (Utc::now() + Duration::hours(7)).format("%d/%m/%Y %H:%M WIB").to_string();
    let period_desc = match (date_from, date_to) {
        (Some(f), Some(t)) => format!("{} s/d {}", f.format("%d/%m/%Y"), t.format("%d/%m/%Y")),
        (Some(f), None) => format!("Sejak {}", f.format("%d/%m/%Y")),
        (None, Some(t)) => format!("Sampai {}", t.format("%d/%m/%Y")),
        (None, None) => "Semua Waktu".to_string(),
    };

    // ---------------- SHEET 1: Ringkasan Keuangan ----------------
    {
        let ws = wb.add_worksheet();
        let _ = ws.set_name("Ringkasan Keuangan");
        let _ = ws.set_column_width(0, 38.0);
        let _ = ws.set_column_width(1, 24.0);
        let _ = ws.set_column_width(2, 42.0);

        let _ = ws.write_with_format(0, 0, &format!("LAPORAN KEUANGAN — {}", store_name.to_uppercase()), &title_fmt);
        let _ = ws.write_with_format(1, 0, &format!("Periode: {period_desc}"), &subtitle_fmt);
        let _ = ws.write_with_format(2, 0, &format!("Diekspor: {now_wib_str} | Mode Toko Saat Ini: {}", if profit_mode == "DAILY_PURCHASE" { "Belanja Harian" } else { "HPP per Produk" }), &subtitle_fmt);

        let _ = ws.write_with_format(4, 0, "Komponen Laporan", &header_fmt);
        let _ = ws.write_with_format(4, 1, "Nilai", &header_fmt);
        let _ = ws.write_with_format(4, 2, "Keterangan", &header_fmt);

        let rev_note = format!("Mode HPP: Rp{cogs_rev} | Mode Belanja Harian: Rp{dp_rev}");
        let summary_rows: Vec<(&str, f64, bool, &str)> = vec![
            ("Transaksi Selesai", done_count as f64, false, "Jumlah pesanan berstatus selesai"),
            ("Transaksi Dibatalkan", cancel_count as f64, false, "Tidak masuk perhitungan omzet"),
            ("Total Omzet Penjualan (Rp)", total_rev as f64, true, rev_note.as_str()),
            ("Total Modal HPP Item Terjual (Rp)", cogs_hpp as f64, true, "Khusus transaksi dengan snapshot mode HPP (COGS)"),
            ("Total Belanja Modal Harian (Rp)", total_dp_cost as f64, true, "Dari sesi input stok pada mode Belanja Harian"),
            ("Total Modal Keseluruhan (Rp)", (cogs_hpp + total_dp_cost) as f64, true, "Gabungan HPP + Belanja Modal Harian"),
        ];

        for (idx, (label, val, is_rp, note)) in summary_rows.iter().enumerate() {
            let row = (5 + idx) as u32;
            let _ = ws.write_with_format(row, 0, *label, &label_bold_fmt);
            if *is_rp {
                let _ = ws.write_with_format(row, 1, *val, &rp_fmt);
            } else {
                let _ = ws.write_with_format(row, 1, *val, &int_fmt);
            }
            let _ = ws.write_with_format(row, 2, *note, &text_fmt);
        }

        // Profit row using Excel formula: =B8-B11 (Omzet row 8 - Total Modal row 11, 1-indexed)
        let _ = ws.write_with_format(11, 0, "Laba Kotor / Profit Bersih (Rp)", &profit_fmt);
        let _ = ws.write_formula_with_format(11, 1, "=B8-B11", &profit_fmt);
        let _ = ws.write_with_format(11, 2, "Total Omzet dikurangi Total Modal (akurat lintas perubahan mode)", &text_fmt);

        let _ = ws.write_with_format(12, 0, "Biaya Layanan Platform (Rp)", &label_bold_fmt);
        let _ = ws.write_with_format(12, 1, if is_trial { 0.0 } else { total_fee as f64 }, &rp_bold_fmt);
        let _ = ws.write_with_format(
            12,
            2,
            if is_trial {
                format!("Masa Uji Coba Gratis (Simulasi: Rp{total_fee} — Rp500/qty Online QR, gratis >5 qty & Kasir POS)")
            } else {
                "Rp500/qty untuk order Online QR selesai dengan total qty <= 5 (ditanggung pelanggan, gratis >5 qty & Kasir POS)".to_string()
            },
            &text_fmt,
        );
    }

    // ---------------- SHEET 2: Rekap Harian ----------------
    {
        let ws = wb.add_worksheet();
        let _ = ws.set_name("Rekap Harian");
        let widths = [14.0, 20.0, 12.0, 12.0, 18.0, 18.0, 20.0, 18.0, 16.0];
        for (c, w) in widths.iter().enumerate() {
            let _ = ws.set_column_width(c as u16, *w);
        }
        let headers = [
            "Tanggal",
            "Mode Laba",
            "Selesai",
            "Batal",
            "Omzet (Rp)",
            "Modal HPP (Rp)",
            "Belanja Harian (Rp)",
            "Laba Kotor (Rp)",
            "Biaya Layanan (Rp)",
        ];
        for (c, h) in headers.iter().enumerate() {
            let _ = ws.write_with_format(0, c as u16, *h, &header_fmt);
        }

        let mut r_idx: u32 = 1;
        for (dt, agg) in day_map.iter().rev() {
            let mode_lbl = if agg.cogs_orders > 0 && (agg.dp_orders > 0 || agg.dp_cost > 0) {
                "Campuran (HPP & Harian)"
            } else if agg.dp_orders > 0 || agg.dp_cost > 0 {
                "Belanja Harian"
            } else {
                "HPP (COGS)"
            };
            let excel_row = r_idx + 1;
            let _ = ws.write_with_format(r_idx, 0, &dt.format("%Y-%m-%d").to_string(), &center_fmt);
            let _ = ws.write_with_format(r_idx, 1, mode_lbl, &text_fmt);
            let _ = ws.write_with_format(r_idx, 2, agg.done_count as f64, &int_fmt);
            let _ = ws.write_with_format(r_idx, 3, agg.cancel_count as f64, &int_fmt);
            let _ = ws.write_with_format(r_idx, 4, agg.revenue as f64, &rp_fmt);
            let _ = ws.write_with_format(r_idx, 5, agg.cogs_hpp as f64, &rp_fmt);
            let _ = ws.write_with_format(r_idx, 6, agg.dp_cost as f64, &rp_fmt);
            let _ = ws.write_formula_with_format(r_idx, 7, format!("=E{excel_row}-F{excel_row}-G{excel_row}").as_str(), &rp_bold_fmt);
            let _ = ws.write_with_format(r_idx, 8, agg.fee as f64, &rp_fmt);
            r_idx += 1;
        }

        if r_idx > 1 {
            let last_data_row = r_idx;
            let _ = ws.write_with_format(r_idx, 0, "TOTAL", &total_label_fmt);
            let _ = ws.write_with_format(r_idx, 1, "", &total_label_fmt);
            for (c, col_char) in [(2u16, 'C'), (3, 'D')] {
                let _ = ws.write_formula_with_format(r_idx, c, format!("=SUM({col_char}2:{col_char}{last_data_row})").as_str(), &total_label_fmt);
            }
            for (c, col_char) in [(4u16, 'E'), (5, 'F'), (6, 'G'), (7, 'H'), (8, 'I')] {
                let _ = ws.write_formula_with_format(r_idx, c, format!("=SUM({col_char}2:{col_char}{last_data_row})").as_str(), &total_rp_fmt);
            }
        }
    }

    // ---------------- SHEET 3: Detail Transaksi ----------------
    {
        let ws = wb.add_worksheet();
        let _ = ws.set_name("Detail Transaksi");
        let widths = [6.0, 10.0, 14.0, 18.0, 12.0, 20.0, 20.0, 38.0, 12.0, 16.0, 15.0, 15.0, 18.0, 15.0, 14.0, 24.0];
        for (c, w) in widths.iter().enumerate() {
            let _ = ws.set_column_width(c as u16, *w);
        }
        let headers = [
            "No",
            "Antrean",
            "Kode Ref",
            "Waktu (WIB)",
            "Sumber",
            "Nama Pemesan",
            "Pengambilan / Meja",
            "Item Pesanan",
            "Metode",
            "Mode Laba",
            "Omzet (Rp)",
            "Modal HPP (Rp)",
            "Profit Order (Rp)",
            "Biaya Layanan (Rp)",
            "Status",
            "Catatan / Alasan Batal",
        ];
        for (c, h) in headers.iter().enumerate() {
            let _ = ws.write_with_format(0, c as u16, *h, &header_fmt);
        }

        let mut r_idx: u32 = 1;
        for (idx, r) in order_rows.iter().enumerate() {
            let is_done = r.status == "done" && r.refund_amount_cents == 0;
            let is_dp = r.profit_mode == "DAILY_PURCHASE";
            let loc = match r.fulfillment.as_str() {
                "delivery" if !r.table_id.is_empty() => format!("Antar ke Meja ({})", r.table_id),
                "delivery" => "Antar ke Meja".to_string(),
                "pickup" => "Pick Up".to_string(),
                _ => "Bungkus".to_string(),
            };
            let items_str = items_map.get(&r.id).map(|v| v.join("; ")).unwrap_or_default();
            let net_rev = if is_done {
                owner_net_revenue_cents(r.total_cents, r.platform_fee_cents, r.refund_amount_cents) as f64
            } else {
                0.0
            };
            let fee = if is_done {
                calculate_platform_fee_cents(&r.source, r.total_qty, false) as f64
            } else {
                0.0
            };
            let status_txt = match r.status.as_str() {
                "done" => "Selesai",
                "cancelled" => "Dibatalkan",
                "cooking" => "Dimasak",
                _ => "Menunggu",
            };
            let note_txt = if r.status == "cancelled" {
                r.cancel_reason.as_deref().unwrap_or("Dibatalkan")
            } else {
                r.note.as_str()
            };

            let _ = ws.write_with_format(r_idx, 0, (idx + 1) as f64, &int_fmt);
            let _ = ws.write_with_format(r_idx, 1, &format!("#{:02}", r.queue_number), &center_fmt);
            let _ = ws.write_with_format(r_idx, 2, &r.ref_code, &text_fmt);
            let _ = ws.write_with_format(r_idx, 3, &r.created_wib.format("%d/%m/%Y %H:%M").to_string(), &center_fmt);
            let _ = ws.write_with_format(r_idx, 4, if r.source == "qr" { "Online QR" } else { "Kasir POS" }, &center_fmt);
            let _ = ws.write_with_format(r_idx, 5, &r.customer_name, &text_fmt);
            let _ = ws.write_with_format(r_idx, 6, &loc, &text_fmt);
            let _ = ws.write_with_format(r_idx, 7, &items_str, &wrap_fmt);
            let _ = ws.write_with_format(r_idx, 8, if r.pay_method == "cash" { "Tunai" } else { "QRIS" }, &center_fmt);
            let _ = ws.write_with_format(r_idx, 9, if is_dp { "Belanja Harian" } else { "HPP (COGS)" }, &center_fmt);
            let _ = ws.write_with_format(r_idx, 10, net_rev, &rp_fmt);
            if !is_done {
                let _ = ws.write_with_format(r_idx, 11, 0.0, &rp_fmt);
                let _ = ws.write_with_format(r_idx, 12, 0.0, &rp_fmt);
            } else if is_dp {
                let _ = ws.write_with_format(r_idx, 11, "-", &center_fmt);
                let _ = ws.write_with_format(r_idx, 12, "Ikut Rekap Harian", &center_fmt);
            } else {
                let _ = ws.write_with_format(r_idx, 11, r.hpp_cents as f64, &rp_fmt);
                let excel_row = r_idx + 1;
                let _ = ws.write_formula_with_format(r_idx, 12, format!("=K{excel_row}-L{excel_row}").as_str(), &rp_fmt);
            }
            let _ = ws.write_with_format(r_idx, 13, fee, &rp_fmt);
            let _ = ws.write_with_format(r_idx, 14, status_txt, &center_fmt);
            let _ = ws.write_with_format(r_idx, 15, note_txt, &wrap_fmt);
            r_idx += 1;
        }

        if r_idx > 1 {
            let last_data_row = r_idx;
            let _ = ws.write_with_format(r_idx, 0, "TOTAL", &total_label_fmt);
            for c in 1..10 {
                let _ = ws.write_with_format(r_idx, c, "", &total_label_fmt);
            }
            let _ = ws.write_formula_with_format(r_idx, 10, format!("=SUM(K2:K{last_data_row})").as_str(), &total_rp_fmt);
            let _ = ws.write_with_format(r_idx, 11, "", &total_label_fmt);
            let _ = ws.write_with_format(r_idx, 12, "", &total_label_fmt);
            let _ = ws.write_formula_with_format(r_idx, 13, format!("=SUM(N2:N{last_data_row})").as_str(), &total_rp_fmt);
            let _ = ws.write_with_format(r_idx, 14, "", &total_label_fmt);
            let _ = ws.write_with_format(r_idx, 15, "", &total_label_fmt);
        }
    }

    // ---------------- SHEET 4: Log Belanja Harian ----------------
    {
        let ws = wb.add_worksheet();
        let _ = ws.set_name("Log Belanja Harian");
        let widths = [6.0, 18.0, 20.0, 22.0, 36.0, 16.0];
        for (c, w) in widths.iter().enumerate() {
            let _ = ws.set_column_width(c as u16, *w);
        }
        let headers = [
            "No",
            "Tanggal Pembukuan",
            "Waktu Input (WIB)",
            "Total Biaya Belanja (Rp)",
            "Catatan",
            "Diinput Oleh",
        ];
        for (c, h) in headers.iter().enumerate() {
            let _ = ws.write_with_format(0, c as u16, *h, &header_fmt);
        }
        let mut r_idx: u32 = 1;
        for (idx, d) in dp_rows.iter().enumerate() {
            let _ = ws.write_with_format(r_idx, 0, (idx + 1) as f64, &int_fmt);
            let _ = ws.write_with_format(r_idx, 1, &d.purchase_date.format("%Y-%m-%d").to_string(), &center_fmt);
            let _ = ws.write_with_format(r_idx, 2, &d.created_wib.format("%d/%m/%Y %H:%M").to_string(), &center_fmt);
            let _ = ws.write_with_format(r_idx, 3, d.total_cost_cents as f64, &rp_fmt);
            let _ = ws.write_with_format(r_idx, 4, if d.notes.is_empty() { "-" } else { d.notes.as_str() }, &wrap_fmt);
            let _ = ws.write_with_format(r_idx, 5, d.username.as_deref().unwrap_or("Staff"), &center_fmt);
            r_idx += 1;
        }
        if r_idx > 1 {
            let last_data_row = r_idx;
            let _ = ws.write_with_format(r_idx, 0, "TOTAL", &total_label_fmt);
            let _ = ws.write_with_format(r_idx, 1, "", &total_label_fmt);
            let _ = ws.write_with_format(r_idx, 2, "", &total_label_fmt);
            let _ = ws.write_formula_with_format(r_idx, 3, format!("=SUM(D2:D{last_data_row})").as_str(), &total_rp_fmt);
            let _ = ws.write_with_format(r_idx, 4, "", &total_label_fmt);
            let _ = ws.write_with_format(r_idx, 5, "", &total_label_fmt);
        }
    }

    let bytes = wb
        .save_to_buffer()
        .map_err(|e| AppError::Internal(format!("Gagal membuat file Excel: {e}")))?;

    let today_str = (Utc::now() + Duration::hours(7)).format("%Y-%m-%d").to_string();
    Ok(HttpResponse::Ok()
        .content_type("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
        .insert_header((
            "Content-Disposition",
            format!("attachment; filename=\"laporan-keuangan-dadar-mercon-{today_str}.xlsx\""),
        ))
        .body(bytes))
}

#[derive(Deserialize)]
pub struct UpdateOrderStatusReq {
    pub action: String,
    pub reject_reason: Option<String>,
    pub cancel_reason: Option<String>,
    pub prep_minutes: Option<i32>,
    pub with_refund: Option<bool>,
}

#[patch("/admin/orders/{id}/status")]
pub async fn update_order_status(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    push: web::Data<PushService>,
    path: web::Path<Uuid>,
    body: web::Json<UpdateOrderStatusReq>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let order_id = path.into_inner();

    let current = sqlx::query_as::<
        _,
        (
            String,
            String,
            i32,
            i32,
            Option<String>,
            i32,
            String,
            bool,
            Option<DateTime<Utc>>,
        ),
    >(
        "SELECT status::text, payment_status::text, prep_minutes, queue_number, browser_id, total_cents, customer_name, is_scheduled_booking, scheduled_pickup_at
         FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_optional(pool.get_ref())
    .await?
    .ok_or_else(|| AppError::NotFound("Pesanan tidak ditemukan".into()))?;

    let (
        status,
        payment_status,
        default_prep,
        queue_number,
        browser_id,
        total_cents,
        customer_name,
        is_scheduled_booking,
        scheduled_pickup_at,
    ) = current;
    let mut reject_result: Option<ProofRejectionOutcome> = None;

    match body.action.as_str() {
        "verify_payment" => {
            if status != "waiting" || payment_status != "claimed" {
                return Err(AppError::BadRequest(
                    "Pembayaran hanya bisa diverifikasi jika status waiting & payment claimed".into(),
                ));
            }
            sqlx::query(
                "UPDATE orders SET payment_status = 'paid', proof_reject_reason = NULL WHERE id = $1",
            )
            .bind(order_id)
            .execute(pool.get_ref())
            .await?;

            hub.publish("payment.verified", serde_json::json!({ "order_id": order_id }))
                .await;
            push.notify_order(
                pool.get_ref(),
                order_id,
                if is_scheduled_booking {
                    "Pembayaran Booking Diterima"
                } else {
                    "Pembayaran Diterima"
                },
                &format!("Pembayaran antrean #{queue_number:03} telah diverifikasi kasir."),
                &format!("/order/{order_id}"),
                &format!("order-pay-{order_id}"),
            )
            .await;
        }
        "reject_payment" => {
            if status != "waiting" || payment_status != "claimed" {
                return Err(AppError::BadRequest(
                    "Pembayaran hanya bisa ditolak jika status waiting & payment claimed".into(),
                ));
            }
            let reason = body
                .reject_reason
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Bukti pembayaran tidak valid atau nominal tidak sesuai");

            let mut tx = pool.begin().await?;
            let outcome =
                record_proof_rejection_tx(&mut tx, order_id, browser_id.as_deref()).await?;

            if outcome.is_suspended {
                let suspend_reason = outcome
                    .suspend_reason
                    .as_deref()
                    .unwrap_or(reason);

                sqlx::query(
                    "UPDATE orders
                     SET payment_status = 'rejected',
                         proof_reject_reason = $2,
                         status = 'cancelled',
                         canceled = TRUE,
                         cancel_reason = $2,
                         canceled_at = NOW()
                     WHERE id = $1",
                )
                .bind(order_id)
                .bind(suspend_reason)
                .execute(&mut *tx)
                .await?;

                let restored = restore_order_stock_tx(&mut tx, order_id).await?;
                reverse_order_commission_tx(&mut tx, order_id).await?;
                tx.commit().await?;

                hub.publish(
                    "payment.rejected",
                    serde_json::json!({
                        "order_id": order_id,
                        "reject_reason": suspend_reason,
                        "is_suspended": true,
                        "count": outcome.count,
                        "max_count": outcome.max_count,
                    }),
                )
                .await;
                hub.publish(
                    "order.cancelled",
                    serde_json::json!({
                        "order_id": order_id,
                        "cancel_reason": suspend_reason,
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
                if let Some(ref bid) = browser_id {
                    hub.publish(
                        "customer.suspended",
                        serde_json::json!({
                            "browser_id": bid,
                            "suspended_until": outcome.suspended_until,
                            "suspend_category": "proof_rejection",
                            "suspend_reason": suspend_reason,
                        }),
                    )
                    .await;
                }
                push.notify_order(
                    pool.get_ref(),
                    order_id,
                    "Pesanan Dibatalkan & Browser Ditangguhkan",
                    suspend_reason,
                    &format!("/order/{order_id}"),
                    &format!("order-reject-{order_id}"),
                )
                .await;
            } else {
                sqlx::query(
                    "UPDATE orders SET payment_status = 'rejected', proof_reject_reason = $2 WHERE id = $1",
                )
                .bind(order_id)
                .bind(reason)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;

                hub.publish(
                    "payment.rejected",
                    serde_json::json!({
                        "order_id": order_id,
                        "reject_reason": reason,
                        "is_suspended": false,
                        "count": outcome.count,
                        "max_count": outcome.max_count,
                    }),
                )
                .await;
                push.notify_order(
                    pool.get_ref(),
                    order_id,
                    "Bukti Pembayaran Ditolak",
                    reason,
                    &format!("/pay/{order_id}"),
                    &format!("order-reject-{order_id}"),
                )
                .await;
            }
            reject_result = Some(outcome);
        }
        "start_cooking" => {
            if status != "waiting" || payment_status != "paid" {
                return Err(AppError::BadRequest(
                    "Pesanan hanya bisa dimasak jika status waiting & sudah lunas".into(),
                ));
            }
            let prep = body.prep_minutes.unwrap_or(default_prep).clamp(1, 120);
            let eta_at = if is_scheduled_booking {
                scheduled_pickup_at.unwrap_or_else(|| Utc::now() + Duration::minutes(prep as i64))
            } else {
                Utc::now() + Duration::minutes(prep as i64)
            };

            sqlx::query(
                "UPDATE orders SET status = 'cooking', eta_at = $2, prep_minutes = $3 WHERE id = $1",
            )
            .bind(order_id)
            .bind(eta_at)
            .bind(prep)
            .execute(pool.get_ref())
            .await?;

            let updated_at = Utc::now().timestamp_millis();
            hub.publish(
                "order.status_changed",
                serde_json::json!({
                    "order_id": order_id,
                    "status": "cooking",
                    "eta_at": eta_at.timestamp_millis(),
                    "updated_at": updated_at,
                }),
            )
            .await;
            push.notify_order(
                pool.get_ref(),
                order_id,
                if is_scheduled_booking {
                    "Pesanan Booking Diproses"
                } else {
                    "Pesanan Sedang Dimasak"
                },
                &if is_scheduled_booking {
                    format!("Booking #{queue_number:03} sedang disiapkan sesuai jadwal pengambilan.")
                } else {
                    format!("Antrean #{queue_number:03} sedang disiapkan (~{prep} menit).")
                },
                &format!("/order/{order_id}"),
                &format!("order-cook-{order_id}"),
            )
            .await;
        }
        "mark_booking_ready" => {
            if !is_scheduled_booking || status != "cooking" {
                return Err(AppError::BadRequest(
                    "Hanya pesanan booking berstatus cooking yang bisa ditandai selesai dibuat".into(),
                ));
            }
            let ready_at: DateTime<Utc> = sqlx::query_scalar(
                "UPDATE orders SET booking_ready_at = COALESCE(booking_ready_at, NOW()) WHERE id = $1 RETURNING booking_ready_at",
            )
            .bind(order_id)
            .fetch_one(pool.get_ref())
            .await?;

            let updated_at = Utc::now().timestamp_millis();
            hub.publish(
                "order.status_changed",
                serde_json::json!({
                    "order_id": order_id,
                    "status": "cooking",
                    "booking_ready_at": ready_at.timestamp_millis(),
                    "updated_at": updated_at,
                }),
            )
            .await;
            push.notify_order(
                pool.get_ref(),
                order_id,
                "Pesanan Booking Siap Diambil!",
                &format!("Booking #{queue_number:03} telah selesai dibuat dan siap diambil di kedai."),
                &format!("/order/{order_id}"),
                &format!("order-booking-ready-{order_id}"),
            )
            .await;
        }
        "mark_booking_picked_up" => {
            if !is_scheduled_booking || status != "cooking" {
                return Err(AppError::BadRequest(
                    "Hanya pesanan booking berstatus cooking yang bisa ditandai telah diambil".into(),
                ));
            }
            let (ready_at, picked_at): (DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
                "UPDATE orders
                 SET status = 'done',
                     booking_ready_at = COALESCE(booking_ready_at, NOW()),
                     booking_picked_up_at = NOW(),
                     done_at = COALESCE(done_at, NOW())
                 WHERE id = $1
                 RETURNING booking_ready_at, booking_picked_up_at",
            )
            .bind(order_id)
            .fetch_one(pool.get_ref())
            .await?;

            let updated_at = Utc::now().timestamp_millis();
            hub.publish(
                "order.status_changed",
                serde_json::json!({
                    "order_id": order_id,
                    "status": "done",
                    "booking_ready_at": ready_at.timestamp_millis(),
                    "booking_picked_up_at": picked_at.timestamp_millis(),
                    "updated_at": updated_at,
                }),
            )
            .await;
            push.notify_order(
                pool.get_ref(),
                order_id,
                "Pesanan Booking Selesai",
                &format!("Booking #{queue_number:03} telah diambil. Terima kasih!"),
                &format!("/order/{order_id}"),
                &format!("order-done-{order_id}"),
            )
            .await;
        }
        "mark_done" => {
            if status != "cooking" {
                return Err(AppError::BadRequest(
                    "Pesanan hanya bisa ditandai selesai dari status cooking".into(),
                ));
            }
            sqlx::query("UPDATE orders SET status = 'done', done_at = COALESCE(done_at, NOW()) WHERE id = $1")
                .bind(order_id)
                .execute(pool.get_ref())
                .await?;

            let updated_at = Utc::now().timestamp_millis();
            hub.publish(
                "order.status_changed",
                serde_json::json!({
                    "order_id": order_id,
                    "status": "done",
                    "updated_at": updated_at,
                }),
            )
            .await;
            push.notify_order(
                pool.get_ref(),
                order_id,
                "Pesanan Siap!",
                &format!("Antrean #{queue_number:03} sudah selesai dan siap dinikmati."),
                &format!("/order/{order_id}"),
                &format!("order-done-{order_id}"),
            )
            .await;
        }
        "cancel" => {
            if status == "done" || status == "cancelled" {
                return Err(AppError::BadRequest(
                    "Pesanan yang sudah selesai atau dibatalkan tidak dapat dibatalkan".into(),
                ));
            }
            let reason = body
                .cancel_reason
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Dibatalkan oleh kasir");

            let should_create_refund = body.with_refund.unwrap_or(payment_status == "paid")
                && matches!(payment_status.as_str(), "paid" | "claimed");

            let mut tx = pool.begin().await?;
            sqlx::query(
                "UPDATE orders SET status = 'cancelled', canceled = TRUE, cancel_reason = $2, canceled_at = NOW() WHERE id = $1",
            )
            .bind(order_id)
            .bind(reason)
            .execute(&mut *tx)
            .await?;

            let restored = restore_order_stock_tx(&mut tx, order_id).await?;

            let created_refund_dispute_id = if should_create_refund {
                let has_refund: bool = sqlx::query_scalar(
                    "SELECT EXISTS(
                        SELECT 1 FROM disputes
                        WHERE order_id = $1 AND type = 'refund'
                          AND status IN ('open', 'reviewing', 'approved', 'resolved')
                    )",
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
                            'store_cancel', 'Pembatalan & Refund oleh Kedai', $4, '[]'::jsonb
                        )
                        "#,
                    )
                    .bind(dispute_id)
                    .bind(order_id)
                    .bind(total_cents)
                    .bind(reason)
                    .execute(&mut *tx)
                    .await?;
                    Some(dispute_id)
                } else {
                    None
                }
            } else {
                None
            };

            reverse_order_commission_tx(&mut tx, order_id).await?;
            tx.commit().await?;

            let updated_at = Utc::now().timestamp_millis();
            hub.publish(
                "order.cancelled",
                serde_json::json!({ "order_id": order_id, "cancel_reason": reason }),
            )
            .await;
            hub.publish(
                "order.status_changed",
                serde_json::json!({
                    "order_id": order_id,
                    "status": "cancelled",
                    "updated_at": updated_at,
                }),
            )
            .await;
            if restored {
                hub.publish("stock.updated", serde_json::json!({})).await;
            }
            if let Some(dispute_id) = created_refund_dispute_id {
                hub.publish(
                    "dispute.updated",
                    serde_json::json!({
                        "dispute_id": dispute_id,
                        "order_id": order_id,
                        "type": "refund",
                        "status": "open",
                        "reason": "store_cancel",
                        "amount_cents": total_cents,
                        "queue_number": queue_number,
                        "customer_name": &customer_name,
                    }),
                )
                .await;
                push.notify_order(
                    pool.get_ref(),
                    order_id,
                    "Pesanan Dibatalkan — Status Refund",
                    &format!(
                        "Pesanan #{queue_number:03} dibatalkan kedai ({reason}). Klik untuk proses pengembalian dana via WhatsApp (maks. 1×24 jam)."
                    ),
                    &format!("/order/{order_id}"),
                    &format!("order-refund-store-{order_id}"),
                )
                .await;
            } else {
                push.notify_order(
                    pool.get_ref(),
                    order_id,
                    "Pesanan Dibatalkan",
                    reason,
                    &format!("/order/{order_id}"),
                    &format!("order-cancel-{order_id}"),
                )
                .await;
            }
        }
        other => {
            return Err(AppError::BadRequest(format!("Action '{other}' tidak dikenal")));
        }
    }

    #[derive(Serialize)]
    struct StatusUpdateResp {
        #[serde(flatten)]
        order: OrderDto,
        #[serde(skip_serializing_if = "Option::is_none")]
        reject_result: Option<ProofRejectionOutcome>,
    }

    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Ok().json(StatusUpdateResp {
        order: dto,
        reject_result,
    }))
}

#[derive(Deserialize)]
pub struct ExtendEtaReq {
    pub extra_minutes: i32,
}

#[patch("/admin/orders/{id}/eta")]
pub async fn extend_order_eta(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
    body: web::Json<ExtendEtaReq>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    if !(1..=120).contains(&body.extra_minutes) {
        return Err(AppError::BadRequest(
            "extra_minutes harus antara 1 sampai 120".into(),
        ));
    }

    let order_id = path.into_inner();
    let eta_at: Option<chrono::DateTime<Utc>> = sqlx::query_scalar(
        "UPDATE orders
         SET eta_at = COALESCE(eta_at, NOW()) + make_interval(mins => $2),
             eta_adjusted = TRUE
         WHERE id = $1 AND status = 'cooking'
         RETURNING eta_at",
    )
    .bind(order_id)
    .bind(body.extra_minutes)
    .fetch_optional(pool.get_ref())
    .await?;

    let Some(next_eta) = eta_at else {
        return Err(AppError::BadRequest(
            "Pesanan tidak ditemukan atau tidak sedang dimasak".into(),
        ));
    };

    hub.publish(
        "order.status_changed",
        serde_json::json!({
            "order_id": order_id,
            "status": "cooking",
            "eta_at": next_eta.timestamp_millis(),
            "updated_at": Utc::now().timestamp_millis(),
        }),
    )
    .await;

    let dto = build_order_dto(pool.get_ref(), Some(&r2), order_id).await?;
    Ok(HttpResponse::Ok().json(dto))
}

// ============================================================
// CATEGORIES CRUD
// ============================================================

#[derive(Deserialize)]
pub struct CreateCategoryReq {
    pub slug: String,
    pub label: String,
    #[serde(default)]
    pub sort_order: i32,
}

#[post("/admin/categories")]
pub async fn create_category(
    user: AuthUser,
    pool: web::Data<PgPool>,
    body: web::Json<CreateCategoryReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let slug = body.slug.trim().to_lowercase();
    let label = body.label.trim();
    if slug.is_empty() || label.is_empty() {
        return Err(AppError::BadRequest("Slug dan label kategori wajib diisi".into()));
    }

    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO categories (id, slug, label, sort_order, is_default) VALUES ($1, $2, $3, $4, FALSE)",
    )
    .bind(id)
    .bind(&slug)
    .bind(label)
    .bind(body.sort_order)
    .execute(pool.get_ref())
    .await
    .map_err(|e| {
        if e.to_string().contains("unique") {
            AppError::Conflict("Slug kategori sudah digunakan".into())
        } else {
            AppError::Db(e)
        }
    })?;

    Ok(HttpResponse::Created().json(serde_json::json!({
        "id": id,
        "slug": slug,
        "label": label,
        "sort_order": body.sort_order,
        "is_default": false,
    })))
}

#[derive(Deserialize)]
pub struct UpdateCategoryReq {
    pub slug: Option<String>,
    pub label: Option<String>,
    pub sort_order: Option<i32>,
}

#[patch("/admin/categories/{id}")]
pub async fn update_category(
    user: AuthUser,
    pool: web::Data<PgPool>,
    path: web::Path<Uuid>,
    body: web::Json<UpdateCategoryReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();

    let res = sqlx::query(
        "UPDATE categories SET
            slug = COALESCE($2, slug),
            label = COALESCE($3, label),
            sort_order = COALESCE($4, sort_order)
         WHERE id = $1",
    )
    .bind(id)
    .bind(body.slug.as_deref().map(|s| s.trim().to_lowercase()))
    .bind(body.label.as_deref().map(str::trim))
    .bind(body.sort_order)
    .execute(pool.get_ref())
    .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::NotFound("Kategori tidak ditemukan".into()));
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[delete("/admin/categories/{id}")]
pub async fn delete_category(
    user: AuthUser,
    pool: web::Data<PgPool>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();

    let is_default: Option<bool> =
        sqlx::query_scalar("SELECT is_default FROM categories WHERE id = $1")
            .bind(id)
            .fetch_optional(pool.get_ref())
            .await?;

    match is_default {
        None => return Err(AppError::NotFound("Kategori tidak ditemukan".into())),
        Some(true) => {
            return Err(AppError::BadRequest(
                "Kategori bawaan tidak dapat dihapus".into(),
            ))
        }
        Some(false) => {}
    }

    let in_use: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM menu_items WHERE category_id = $1)")
            .bind(id)
            .fetch_one(pool.get_ref())
            .await?;
    if in_use {
        return Err(AppError::Conflict(
            "Kategori masih dipakai oleh menu. Pindahkan menu terlebih dahulu.".into(),
        ));
    }

    sqlx::query("DELETE FROM categories WHERE id = $1")
        .bind(id)
        .execute(pool.get_ref())
        .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

// ============================================================
// MENU & ADDONS CRUD
// ============================================================

#[derive(Serialize)]
pub struct AdminMenuItemDto {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
    pub description: String,
    pub detail: String,
    pub price_cents: i32,
    pub hpp_cents: i32,
    pub category: CategoryRef,
    pub image_object_key: Option<String>,
    pub image_url: Option<String>,
    pub image_position: String,
    pub is_spicy: bool,
    pub tag: Option<String>,
    pub available: bool,
    pub stock: Option<i32>,
    pub track_daily_stock: bool,
    pub sold_out_auto: bool,
    pub is_archived: bool,
    pub sort_order: i32,
    pub has_addons: bool,
    pub eligible_addon_ids: Vec<Uuid>,
    pub ingredients: Vec<String>,
}

#[derive(Serialize)]
pub struct AdminAddonDto {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
    pub price_cents: i32,
    pub hpp_cents: i32,
    pub available: bool,
    pub stock: Option<i32>,
    pub track_daily_stock: bool,
    pub sold_out_auto: bool,
    pub shared_stock_role: Option<String>,
    pub description: String,
    pub image_url: String,
    pub is_spicy: bool,
    pub sort_order: i32,
}

#[get("/admin/menu")]
pub async fn list_admin_menu(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    #[derive(sqlx::FromRow)]
    struct AdminMenuRow {
        id: Uuid,
        slug: String,
        name: String,
        description: String,
        detail: String,
        price_cents: i32,
        hpp_cents: i32,
        cat_id: Uuid,
        cat_slug: String,
        cat_label: String,
        image_object_key: Option<String>,
        image_url_cache: Option<String>,
        image_position: String,
        is_spicy: bool,
        tag: Option<String>,
        available: bool,
        stock: Option<i32>,
        track_daily_stock: bool,
        sold_out_auto: bool,
        is_archived: bool,
        sort_order: i32,
    }

    let rows = sqlx::query_as::<_, AdminMenuRow>(
        r#"
        SELECT m.id, m.slug, m.name, m.description, m.detail, m.price_cents,
               COALESCE((SELECT pc.hpp_cents FROM product_costs pc WHERE pc.menu_item_id = m.id ORDER BY pc.effective_from DESC LIMIT 1), 0) AS hpp_cents,
               c.id AS cat_id, c.slug AS cat_slug, c.label AS cat_label,
               m.image_object_key, m.image_url_cache, COALESCE(m.image_position, '50% 50%') AS image_position,
               m.is_spicy, m.tag, m.available, m.stock, m.track_daily_stock, m.sold_out_auto, m.is_archived, m.sort_order
        FROM menu_items m
        JOIN categories c ON c.id = m.category_id
        ORDER BY c.sort_order, m.sort_order, m.name
        "#,
    )
    .fetch_all(pool.get_ref())
    .await?;

    let ing_rows = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT menu_item_id, name FROM menu_ingredients ORDER BY sort_order",
    )
    .fetch_all(pool.get_ref())
    .await?;
    let mut ing_map: HashMap<Uuid, Vec<String>> = HashMap::new();
    for (mid, name) in ing_rows {
        ing_map.entry(mid).or_default().push(name);
    }

    let elig_rows = sqlx::query_as::<_, (Uuid, Uuid)>(
        "SELECT menu_item_id, addon_id FROM menu_addon_eligibility",
    )
    .fetch_all(pool.get_ref())
    .await?;
    let mut elig_map: HashMap<Uuid, Vec<Uuid>> = HashMap::new();
    for (mid, aid) in elig_rows {
        elig_map.entry(mid).or_default().push(aid);
    }

    let (items, archived_items): (Vec<AdminMenuItemDto>, Vec<AdminMenuItemDto>) = rows
        .into_iter()
        .map(|r| {
            let image_url = r
                .image_url_cache
                .or_else(|| r.image_object_key.as_deref().map(|k| r2.public_menu_url(k)));
            let eligible = elig_map.remove(&r.id).unwrap_or_default();
            let has_addons = !eligible.is_empty();
            AdminMenuItemDto {
                id: r.id,
                slug: r.slug,
                name: r.name,
                description: r.description,
                detail: r.detail,
                price_cents: r.price_cents,
                hpp_cents: r.hpp_cents,
                category: CategoryRef {
                    id: r.cat_id,
                    slug: r.cat_slug,
                    label: r.cat_label,
                },
                image_object_key: r.image_object_key,
                image_url,
                image_position: r.image_position,
                is_spicy: r.is_spicy,
                tag: r.tag,
                available: r.available,
                stock: r.stock,
                track_daily_stock: r.track_daily_stock,
                sold_out_auto: r.sold_out_auto,
                is_archived: r.is_archived,
                sort_order: r.sort_order,
                has_addons,
                eligible_addon_ids: eligible,
                ingredients: ing_map.remove(&r.id).unwrap_or_default(),
            }
        })
        .partition(|item| !item.is_archived);

    #[derive(sqlx::FromRow)]
    struct AdminAddonRow {
        id: Uuid,
        slug: String,
        name: String,
        price_cents: i32,
        hpp_cents: i32,
        available: bool,
        stock: Option<i32>,
        track_daily_stock: bool,
        sold_out_auto: bool,
        shared_stock_role: Option<String>,
        description: String,
        image_url: String,
        is_spicy: bool,
        sort_order: i32,
    }

    let addons = sqlx::query_as::<_, AdminAddonRow>(
        r#"
        SELECT a.id, a.slug, a.name, a.price_cents,
               COALESCE((SELECT ac.hpp_cents FROM addon_costs ac WHERE ac.addon_id = a.id ORDER BY ac.effective_from DESC LIMIT 1), 0) AS hpp_cents,
               a.available, a.stock, a.track_daily_stock, a.sold_out_auto,
               a.shared_stock_role, a.description, a.image_url, a.is_spicy, a.sort_order
        FROM addons a
        WHERE a.is_archived = FALSE
        ORDER BY a.sort_order, a.name
        "#,
    )
    .fetch_all(pool.get_ref())
    .await?
    .into_iter()
    .map(|r| AdminAddonDto {
        id: r.id,
        slug: r.slug,
        name: r.name,
        price_cents: r.price_cents,
        hpp_cents: r.hpp_cents,
        available: r.available,
        stock: r.stock,
        track_daily_stock: r.track_daily_stock,
        sold_out_auto: r.sold_out_auto,
        shared_stock_role: r.shared_stock_role,
        description: r.description,
        image_url: r.image_url,
        is_spicy: r.is_spicy,
        sort_order: r.sort_order,
    })
    .collect::<Vec<_>>();

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "items": items,
        "archived_items": archived_items,
        "addons": addons,
    })))
}

#[derive(Deserialize)]
pub struct CreateMenuReq {
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub detail: String,
    pub price_cents: i32,
    pub category_id: Uuid,
    pub image_object_key: Option<String>,
    pub image_url_cache: Option<String>,
    #[serde(default = "default_img_pos")]
    pub image_position: String,
    #[serde(default)]
    pub is_spicy: bool,
    pub tag: Option<String>,
    #[serde(default)]
    pub ingredients: Vec<String>,
    #[serde(default)]
    pub hpp_cents: i32,
    #[serde(default)]
    pub sort_order: i32,
    pub available: Option<bool>,
    pub stock: Option<i32>,
    #[serde(default)]
    pub track_daily_stock: bool,
    pub eligible_addon_ids: Option<Vec<Uuid>>,
}

fn default_img_pos() -> String {
    "50% 50%".to_string()
}

#[post("/admin/menu")]
pub async fn create_menu_item(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<CreateMenuReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;

    let slug = body.slug.trim().to_lowercase();
    let name = body.name.trim();
    if slug.is_empty() || name.is_empty() {
        return Err(AppError::BadRequest("Slug dan nama menu wajib diisi".into()));
    }
    if body.price_cents < 0 || body.hpp_cents < 0 {
        return Err(AppError::BadRequest("Harga dan HPP tidak boleh negatif".into()));
    }
    if let Some(s) = body.stock {
        if s < 0 {
            return Err(AppError::BadRequest("Stok minimal 0".into()));
        }
    }

    let id = Uuid::new_v4();
    let image_url_cache = body
        .image_object_key
        .as_deref()
        .filter(|k| !k.is_empty())
        .map(|k| r2.public_menu_url(k))
        .or_else(|| {
            body.image_url_cache
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });

    let stock_val = if body.track_daily_stock {
        Some(body.stock.unwrap_or(0).max(0))
    } else {
        None
    };
    let (avail_val, sold_out_auto) = match stock_val {
        Some(s) if s <= 0 => (false, true),
        _ => (body.available.unwrap_or(true), false),
    };

    let mut tx = pool.begin().await?;

    sqlx::query(
        r#"
        INSERT INTO menu_items (
            id, slug, name, description, detail, price_cents, category_id,
            image_object_key, image_url_cache, image_position, is_spicy, tag,
            available, stock, track_daily_stock, sold_out_auto, sort_order
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        "#,
    )
    .bind(id)
    .bind(&slug)
    .bind(name)
    .bind(body.description.trim())
    .bind(body.detail.trim())
    .bind(body.price_cents)
    .bind(body.category_id)
    .bind(&body.image_object_key)
    .bind(&image_url_cache)
    .bind(body.image_position.trim())
    .bind(body.is_spicy)
    .bind(body.tag.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(avail_val)
    .bind(stock_val)
    .bind(body.track_daily_stock)
    .bind(sold_out_auto)
    .bind(body.sort_order)
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        if e.to_string().contains("unique") {
            AppError::Conflict("Slug menu sudah digunakan".into())
        } else {
            AppError::Db(e)
        }
    })?;

    sqlx::query("INSERT INTO product_costs (menu_item_id, hpp_cents) VALUES ($1, $2)")
        .bind(id)
        .bind(body.hpp_cents)
        .execute(&mut *tx)
        .await?;

    for (idx, ing) in body.ingredients.iter().enumerate() {
        let trimmed = ing.trim();
        if !trimmed.is_empty() {
            sqlx::query(
                "INSERT INTO menu_ingredients (menu_item_id, name, sort_order) VALUES ($1, $2, $3)",
            )
            .bind(id)
            .bind(trimmed)
            .bind((idx + 1) as i32)
            .execute(&mut *tx)
            .await?;
        }
    }

    if let Some(ref addon_ids) = body.eligible_addon_ids {
        for aid in addon_ids {
            sqlx::query(
                "INSERT INTO menu_addon_eligibility (menu_item_id, addon_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(*aid)
            .execute(&mut *tx)
            .await?;
        }
    }

    tx.commit().await?;
    hub.publish("stock.updated", serde_json::json!({})).await;

    Ok(HttpResponse::Created().json(serde_json::json!({
        "id": id,
        "slug": slug,
        "name": name,
    })))
}

#[derive(Deserialize)]
pub struct UpdateMenuReq {
    pub slug: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub detail: Option<String>,
    pub price_cents: Option<i32>,
    pub category_id: Option<Uuid>,
    pub image_object_key: Option<String>,
    pub image_url_cache: Option<String>,
    pub image_position: Option<String>,
    pub is_spicy: Option<bool>,
    pub tag: Option<Option<String>>,
    pub available: Option<bool>,
    pub stock: Option<Option<i32>>,
    pub track_daily_stock: Option<bool>,
    pub sort_order: Option<i32>,
    pub ingredients: Option<Vec<String>>,
    pub hpp_cents: Option<i32>,
    pub eligible_addon_ids: Option<Vec<Uuid>>,
}

#[patch("/admin/menu/{id}")]
pub async fn update_menu_item(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
    body: web::Json<UpdateMenuReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();

    if let Some(p) = body.price_cents {
        if p < 0 {
            return Err(AppError::BadRequest("Harga tidak boleh negatif".into()));
        }
    }
    if let Some(h) = body.hpp_cents {
        if h < 0 {
            return Err(AppError::BadRequest("HPP tidak boleh negatif".into()));
        }
    }
    if let Some(Some(s)) = body.stock {
        if s < 0 {
            return Err(AppError::BadRequest("Stok minimal 0".into()));
        }
    }
    if let Some(ref key) = body.image_object_key {
        let expected_prefix = format!("menu/{id}/");
        if !key.is_empty() && !r2.matches_prefix(key, &expected_prefix) {
            return Err(AppError::BadRequest("object_key foto menu tidak valid".into()));
        }
    }

    let mut tx = pool.begin().await?;

    let image_url_cache = body
        .image_object_key
        .as_deref()
        .filter(|k| !k.is_empty())
        .map(|k| r2.public_menu_url(k))
        .or_else(|| {
            body.image_url_cache
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });

    let res = sqlx::query(
        r#"
        UPDATE menu_items SET
            slug              = COALESCE($2, slug),
            name              = COALESCE($3, name),
            description       = COALESCE($4, description),
            detail            = COALESCE($5, detail),
            price_cents       = COALESCE($6, price_cents),
            category_id       = COALESCE($7, category_id),
            image_object_key  = COALESCE($8, image_object_key),
            image_url_cache   = COALESCE($9, image_url_cache),
            image_position    = COALESCE($10, image_position),
            is_spicy          = COALESCE($11, is_spicy),
            available         = COALESCE($12, available),
            track_daily_stock = COALESCE($13, track_daily_stock),
            sort_order        = COALESCE($14, sort_order)
        WHERE id = $1
        "#,
    )
    .bind(id)
    .bind(body.slug.as_deref().map(|s| s.trim().to_lowercase()))
    .bind(body.name.as_deref().map(str::trim))
    .bind(body.description.as_deref().map(str::trim))
    .bind(body.detail.as_deref().map(str::trim))
    .bind(body.price_cents)
    .bind(body.category_id)
    .bind(body.image_object_key.as_deref())
    .bind(image_url_cache)
    .bind(body.image_position.as_deref().map(str::trim))
    .bind(body.is_spicy)
    .bind(body.available)
    .bind(body.track_daily_stock)
    .bind(body.sort_order)
    .execute(&mut *tx)
    .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::NotFound("Menu tidak ditemukan".into()));
    }

    if let Some(stock_opt) = body.stock {
        match stock_opt {
            Some(s) => {
                sqlx::query(
                    "UPDATE menu_items
                     SET stock = $2,
                         available = CASE WHEN $2 <= 0 THEN FALSE WHEN sold_out_auto THEN TRUE ELSE available END,
                         sold_out_auto = CASE WHEN $2 <= 0 THEN TRUE ELSE FALSE END
                     WHERE id = $1",
                )
                .bind(id)
                .bind(s)
                .execute(&mut *tx)
                .await?;
            }
            None => {
                sqlx::query(
                    "UPDATE menu_items
                     SET stock = NULL,
                         available = CASE WHEN sold_out_auto THEN TRUE ELSE available END,
                         sold_out_auto = FALSE
                     WHERE id = $1",
                )
                .bind(id)
                .execute(&mut *tx)
                .await?;
            }
        }
    } else if body.track_daily_stock == Some(false) {
        sqlx::query(
            "UPDATE menu_items
             SET stock = NULL,
                 available = CASE WHEN sold_out_auto THEN TRUE ELSE available END,
                 sold_out_auto = FALSE
             WHERE id = $1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
    }

    if let Some(ref tag_opt) = body.tag {
        sqlx::query("UPDATE menu_items SET tag = $2 WHERE id = $1")
            .bind(id)
            .bind(tag_opt.as_deref().map(str::trim).filter(|s| !s.is_empty()))
            .execute(&mut *tx)
            .await?;
    }

    if let Some(hpp) = body.hpp_cents {
        sqlx::query("INSERT INTO product_costs (menu_item_id, hpp_cents) VALUES ($1, $2)")
            .bind(id)
            .bind(hpp)
            .execute(&mut *tx)
            .await?;
    }

    if let Some(ref ingredients) = body.ingredients {
        sqlx::query("DELETE FROM menu_ingredients WHERE menu_item_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        for (idx, ing) in ingredients.iter().enumerate() {
            let trimmed = ing.trim();
            if !trimmed.is_empty() {
                sqlx::query(
                    "INSERT INTO menu_ingredients (menu_item_id, name, sort_order) VALUES ($1, $2, $3)",
                )
                .bind(id)
                .bind(trimmed)
                .bind((idx + 1) as i32)
                .execute(&mut *tx)
                .await?;
            }
        }
    }

    if let Some(ref addon_ids) = body.eligible_addon_ids {
        sqlx::query("DELETE FROM menu_addon_eligibility WHERE menu_item_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        for aid in addon_ids {
            sqlx::query(
                "INSERT INTO menu_addon_eligibility (menu_item_id, addon_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(*aid)
            .execute(&mut *tx)
            .await?;
        }
    }

    tx.commit().await?;
    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize, Default)]
pub struct DeleteMenuQuery {
    #[serde(default)]
    pub permanent: bool,
}

#[delete("/admin/menu/{id}")]
pub async fn delete_menu_item(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
    query: web::Query<DeleteMenuQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();

    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT slug, image_object_key FROM menu_items WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool.get_ref())
    .await?;
    let Some((slug, image_object_key)) = row else {
        return Err(AppError::NotFound("Menu tidak ditemukan".into()));
    };

    if query.permanent {
        let has_orders: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM order_lines ol
                JOIN orders o ON o.id = ol.order_id
                WHERE (ol.variant_key = $1 OR ol.variant_key LIKE $2)
                  AND o.status IN ('waiting', 'cooking')
            )",
        )
        .bind(&slug)
        .bind(format!("{slug}+%"))
        .fetch_one(pool.get_ref())
        .await?;

        if has_orders {
            return Err(AppError::Conflict(
                "Menu masih digunakan pada pesanan aktif (menunggu/dimasak), sehingga tidak dapat dihapus permanen. Arsipkan terlebih dahulu.".into(),
            ));
        }

        sqlx::query("DELETE FROM menu_items WHERE id = $1")
            .bind(id)
            .execute(pool.get_ref())
            .await?;

        if let Some(key) = image_object_key.as_deref().filter(|k| !k.is_empty()) {
            if let Err(e) = r2.delete_object(key).await {
                tracing::warn!("Failed to delete menu image '{key}' from R2: {e}");
            }
        }

        hub.publish("stock.updated", serde_json::json!({})).await;
        return Ok(HttpResponse::Ok().json(serde_json::json!({
            "ok": true,
            "soft_deleted": false,
            "permanent": true,
        })));
    }

    sqlx::query("UPDATE menu_items SET available = FALSE, is_archived = TRUE WHERE id = $1")
        .bind(id)
        .execute(pool.get_ref())
        .await?;

    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "soft_deleted": true,
        "permanent": false,
    })))
}

#[post("/admin/menu/{id}/restore")]
pub async fn restore_menu_item(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();

    let row: Option<(bool, Option<i32>)> = sqlx::query_as(
        "SELECT track_daily_stock, stock FROM menu_items WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool.get_ref())
    .await?;
    let Some((track_daily_stock, stock)) = row else {
        return Err(AppError::NotFound("Menu tidak ditemukan".into()));
    };

    let (available, sold_out_auto) = if track_daily_stock && stock.unwrap_or(0) <= 0 {
        (false, true)
    } else {
        (true, false)
    };

    sqlx::query(
        "UPDATE menu_items SET is_archived = FALSE, available = $2, sold_out_auto = $3 WHERE id = $1",
    )
    .bind(id)
    .bind(available)
    .bind(sold_out_auto)
    .execute(pool.get_ref())
    .await?;

    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "id": id,
        "available": available,
    })))
}

#[post("/admin/menu/{id}/image/upload-url")]
pub async fn request_menu_image_upload_url(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    path: web::Path<Uuid>,
    body: web::Json<UploadUrlReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let menu_id = path.into_inner();

    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM menu_items WHERE id = $1)")
        .bind(menu_id)
        .fetch_one(pool.get_ref())
        .await?;
    if !exists {
        return Err(AppError::NotFound("Menu tidak ditemukan".into()));
    }

    let presigned = r2
        .presign_put(
            UploadContext::MenuProduct(menu_id),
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

#[patch("/admin/menu/{id}/toggle-availability")]
pub async fn toggle_menu_availability(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let id = path.into_inner();

    let available: Option<bool> = sqlx::query_scalar(
        "UPDATE menu_items SET available = NOT available, sold_out_auto = FALSE WHERE id = $1 RETURNING available",
    )
    .bind(id)
    .fetch_optional(pool.get_ref())
    .await?;

    let available = available.ok_or_else(|| AppError::NotFound("Menu tidak ditemukan".into()))?;
    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "id": id, "available": available })))
}

#[derive(Deserialize)]
pub struct CreateAddonReq {
    pub slug: String,
    pub name: String,
    pub price_cents: i32,
    #[serde(default)]
    pub hpp_cents: i32,
    #[serde(default)]
    pub sort_order: i32,
    pub available: Option<bool>,
    pub stock: Option<i32>,
    #[serde(default)]
    pub track_daily_stock: bool,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub image_url: String,
    #[serde(default)]
    pub is_spicy: bool,
}

#[post("/admin/addons")]
pub async fn create_addon(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<CreateAddonReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let slug = body.slug.trim().to_lowercase();
    let name = body.name.trim();
    if slug.is_empty() || name.is_empty() {
        return Err(AppError::BadRequest("Slug dan nama add-on wajib diisi".into()));
    }
    if body.price_cents < 0 || body.hpp_cents < 0 {
        return Err(AppError::BadRequest("Harga dan HPP tidak boleh negatif".into()));
    }
    if let Some(s) = body.stock {
        if s < 0 {
            return Err(AppError::BadRequest("Stok minimal 0".into()));
        }
    }

    let stock_val = if body.track_daily_stock {
        Some(body.stock.unwrap_or(0).max(0))
    } else {
        None
    };
    let (avail_val, sold_out_auto) = match stock_val {
        Some(s) if s <= 0 => (false, true),
        _ => (body.available.unwrap_or(true), false),
    };

    let id = Uuid::new_v4();
    let mut tx = pool.begin().await?;

    sqlx::query(
        "INSERT INTO addons (id, slug, name, price_cents, available, stock, track_daily_stock, sold_out_auto, description, image_url, is_spicy, sort_order)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
    )
    .bind(id)
    .bind(&slug)
    .bind(name)
    .bind(body.price_cents)
    .bind(avail_val)
    .bind(stock_val)
    .bind(body.track_daily_stock)
    .bind(sold_out_auto)
    .bind(body.description.trim())
    .bind(body.image_url.trim())
    .bind(body.is_spicy)
    .bind(body.sort_order)
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        if e.to_string().contains("unique") {
            AppError::Conflict("Slug add-on sudah digunakan".into())
        } else {
            AppError::Db(e)
        }
    })?;

    sqlx::query("INSERT INTO addon_costs (addon_id, hpp_cents) VALUES ($1, $2)")
        .bind(id)
        .bind(body.hpp_cents)
        .execute(&mut *tx)
        .await?;

    // Auto-link eligibility to active menu items with addons (e.g. Nastel)
    sqlx::query(
        "INSERT INTO menu_addon_eligibility (menu_item_id, addon_id)
         SELECT id, $1 FROM menu_items WHERE is_archived = FALSE
         ON CONFLICT DO NOTHING",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    hub.publish("stock.updated", serde_json::json!({})).await;

    Ok(HttpResponse::Created().json(serde_json::json!({
        "id": id,
        "slug": slug,
        "name": name,
        "price_cents": body.price_cents,
        "hpp_cents": body.hpp_cents,
        "available": avail_val,
        "stock": stock_val,
        "track_daily_stock": body.track_daily_stock,
    })))
}

#[derive(Deserialize)]
pub struct UpdateAddonReq {
    pub slug: Option<String>,
    pub name: Option<String>,
    pub price_cents: Option<i32>,
    pub hpp_cents: Option<i32>,
    pub available: Option<bool>,
    pub stock: Option<Option<i32>>,
    pub track_daily_stock: Option<bool>,
    pub description: Option<String>,
    pub image_url: Option<String>,
    pub is_spicy: Option<bool>,
    pub sort_order: Option<i32>,
}

#[patch("/admin/addons/{id}")]
pub async fn update_addon(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
    body: web::Json<UpdateAddonReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();

    if let Some(Some(s)) = body.stock {
        if s < 0 {
            return Err(AppError::BadRequest("Stok minimal 0".into()));
        }
    }

    let mut tx = pool.begin().await?;
    let shared_role: Option<Option<String>> =
        sqlx::query_scalar("SELECT shared_stock_role FROM addons WHERE id = $1")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;

    let Some(shared_role) = shared_role else {
        return Err(AppError::NotFound("Add-on tidak ditemukan".into()));
    };

    let track_val = if shared_role.is_some() {
        Some(false)
    } else {
        body.track_daily_stock
    };

    sqlx::query(
        "UPDATE addons SET
            slug = COALESCE($2, slug),
            name = COALESCE($3, name),
            price_cents = COALESCE($4, price_cents),
            available = COALESCE($5, available),
            track_daily_stock = COALESCE($6, track_daily_stock),
            description = COALESCE($7, description),
            image_url = COALESCE($8, image_url),
            is_spicy = COALESCE($9, is_spicy),
            sort_order = COALESCE($10, sort_order)
         WHERE id = $1",
    )
    .bind(id)
    .bind(body.slug.as_deref().map(|s| s.trim().to_lowercase()))
    .bind(body.name.as_deref().map(str::trim))
    .bind(body.price_cents)
    .bind(body.available)
    .bind(track_val)
    .bind(body.description.as_deref().map(str::trim))
    .bind(body.image_url.as_deref().map(str::trim))
    .bind(body.is_spicy)
    .bind(body.sort_order)
    .execute(&mut *tx)
    .await?;

    if shared_role.is_none() {
        if let Some(stock_opt) = body.stock {
            match stock_opt {
                Some(s) => {
                    sqlx::query(
                        "UPDATE addons
                         SET stock = $2,
                             available = CASE WHEN $2 <= 0 THEN FALSE WHEN sold_out_auto THEN TRUE ELSE available END,
                             sold_out_auto = CASE WHEN $2 <= 0 THEN TRUE ELSE FALSE END
                         WHERE id = $1",
                    )
                    .bind(id)
                    .bind(s)
                    .execute(&mut *tx)
                    .await?;
                }
                None => {
                    sqlx::query(
                        "UPDATE addons
                         SET stock = NULL,
                             available = CASE WHEN sold_out_auto THEN TRUE ELSE available END,
                             sold_out_auto = FALSE
                         WHERE id = $1",
                    )
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                }
            }
        } else if body.track_daily_stock == Some(false) {
            sqlx::query(
                "UPDATE addons
                 SET stock = NULL,
                     available = CASE WHEN sold_out_auto THEN TRUE ELSE available END,
                     sold_out_auto = FALSE
                 WHERE id = $1",
            )
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }
    }

    if let Some(hpp) = body.hpp_cents {
        sqlx::query("INSERT INTO addon_costs (addon_id, hpp_cents) VALUES ($1, $2)")
            .bind(id)
            .bind(hpp)
            .execute(&mut *tx)
            .await?;
    }

    tx.commit().await?;
    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[delete("/admin/addons/{id}")]
pub async fn delete_addon(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();

    let res = sqlx::query("DELETE FROM addons WHERE id = $1")
        .bind(id)
        .execute(pool.get_ref())
        .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::NotFound("Add-on tidak ditemukan".into()));
    }
    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[patch("/admin/addons/{id}/toggle-availability")]
pub async fn toggle_addon_availability(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let id = path.into_inner();

    let available: Option<bool> = sqlx::query_scalar(
        "UPDATE addons SET available = NOT available, sold_out_auto = FALSE WHERE id = $1 RETURNING available",
    )
    .bind(id)
    .fetch_optional(pool.get_ref())
    .await?;

    let available = available.ok_or_else(|| AppError::NotFound("Add-on tidak ditemukan".into()))?;
    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "id": id, "available": available })))
}

#[derive(Deserialize)]
pub struct StockEntryReq {
    pub kind: String, // "menu" | "addon"
    pub id: Uuid,
    pub stock: i32,
}

#[derive(Deserialize)]
pub struct BulkUpdateStockReq {
    pub entries: Vec<StockEntryReq>,
    pub purchase_date: Option<String>,
    pub purchase_cost_cents: Option<i32>,
    pub purchase_notes: Option<String>,
}

#[patch("/admin/stock")]
pub async fn update_daily_stock(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<BulkUpdateStockReq>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    for entry in &body.entries {
        if entry.stock < 0 {
            return Err(AppError::BadRequest("Jumlah porsi minimal 0".into()));
        }
        if !matches!(entry.kind.as_str(), "menu" | "addon") {
            return Err(AppError::BadRequest("Tipe item harus menu atau addon".into()));
        }
    }

    let mut tx = pool.begin().await?;
    let profit_mode: String = sqlx::query_scalar("SELECT profit_mode FROM store_config LIMIT 1")
        .fetch_one(&mut *tx)
        .await?;

    let mut snapshot_items: Vec<serde_json::Value> = Vec::with_capacity(body.entries.len());

    for entry in &body.entries {
        let name: Option<String> = if entry.kind == "menu" {
            sqlx::query_scalar(
                "UPDATE menu_items
                 SET stock = $2,
                     track_daily_stock = TRUE,
                     available = CASE WHEN $2 <= 0 THEN FALSE WHEN sold_out_auto THEN TRUE ELSE available END,
                     sold_out_auto = CASE WHEN $2 <= 0 THEN TRUE ELSE FALSE END
                 WHERE id = $1
                 RETURNING name",
            )
            .bind(entry.id)
            .bind(entry.stock)
            .fetch_optional(&mut *tx)
            .await?
        } else {
            sqlx::query_scalar(
                "UPDATE addons
                 SET stock = $2,
                     track_daily_stock = TRUE,
                     available = CASE WHEN $2 <= 0 THEN FALSE WHEN sold_out_auto THEN TRUE ELSE available END,
                     sold_out_auto = CASE WHEN $2 <= 0 THEN TRUE ELSE FALSE END
                 WHERE id = $1 AND shared_stock_role IS NULL
                 RETURNING name",
            )
            .bind(entry.id)
            .bind(entry.stock)
            .fetch_optional(&mut *tx)
            .await?
        };

        if let Some(n) = name {
            snapshot_items.push(serde_json::json!({
                "kind": entry.kind,
                "id": entry.id,
                "name": n,
                "stock": entry.stock,
            }));
        }
    }

    if profit_mode == "DAILY_PURCHASE" {
        let p_cost = body.purchase_cost_cents.ok_or_else(|| {
            AppError::BadRequest("Total biaya modal belanja wajib diisi pada mode Belanja Harian.".into())
        })?;
        if p_cost < 0 {
            return Err(AppError::BadRequest("Total biaya modal belanja minimal Rp0.".into()));
        }
        let today_wib = (Utc::now() + Duration::hours(7)).date_naive();
        let p_date = match body.purchase_date.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(s) => NaiveDate::parse_from_str(s, "%Y-%m-%d")
                .map_err(|_| AppError::BadRequest("Format tanggal pembukuan harus YYYY-MM-DD.".into()))?,
            None => today_wib,
        };
        let p_notes = body.purchase_notes.as_deref().map(str::trim).unwrap_or("");
        let snapshot_json = serde_json::Value::Array(snapshot_items);

        sqlx::query(
            r#"
            INSERT INTO daily_purchase_logs (purchase_date, total_cost_cents, notes, stock_snapshot, created_by)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(p_date)
        .bind(p_cost)
        .bind(p_notes)
        .bind(snapshot_json)
        .bind(user.id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    hub.publish("stock.updated", serde_json::json!({})).await;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize)]
pub struct DailyPurchasesQuery {
    pub date_from: Option<String>,
    pub date_to: Option<String>,
    pub limit: Option<i64>,
}

#[get("/admin/daily-purchases")]
pub async fn list_daily_purchases(
    user: AuthUser,
    pool: web::Data<PgPool>,
    query: web::Query<DailyPurchasesQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    let date_from = query
        .date_from
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d"))
        .transpose()
        .map_err(|_| AppError::BadRequest("Format date_from harus YYYY-MM-DD".into()))?;
    let date_to = query
        .date_to
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d"))
        .transpose()
        .map_err(|_| AppError::BadRequest("Format date_to harus YYYY-MM-DD".into()))?;
    let limit = query.limit.unwrap_or(30).clamp(1, 200);

    let mut qb = QueryBuilder::new(
        r#"
        SELECT d.id, d.purchase_date, d.total_cost_cents, d.notes, d.stock_snapshot,
               d.created_at, u.username
        FROM daily_purchase_logs d
        LEFT JOIN users u ON u.id = d.created_by
        WHERE 1=1
        "#,
    );
    if let Some(df) = date_from {
        qb.push(" AND d.purchase_date >= ");
        qb.push_bind(df);
    }
    if let Some(dt) = date_to {
        qb.push(" AND d.purchase_date <= ");
        qb.push_bind(dt);
    }
    qb.push(" ORDER BY d.purchase_date DESC, d.created_at DESC LIMIT ");
    qb.push_bind(limit);

    #[derive(sqlx::FromRow)]
    struct DpRow {
        id: Uuid,
        purchase_date: NaiveDate,
        total_cost_cents: i32,
        notes: String,
        stock_snapshot: serde_json::Value,
        created_at: chrono::DateTime<Utc>,
        username: Option<String>,
    }

    let rows: Vec<DpRow> = qb.build_query_as().fetch_all(pool.get_ref()).await?;
    let today_wib = (Utc::now() + Duration::hours(7)).date_naive();
    let today_total_cents: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(total_cost_cents), 0)::bigint FROM daily_purchase_logs WHERE purchase_date = $1",
    )
    .bind(today_wib)
    .fetch_one(pool.get_ref())
    .await?;

    let items: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|r| {
            serde_json::json!({
                "id": r.id,
                "purchase_date": r.purchase_date.format("%Y-%m-%d").to_string(),
                "total_cost_cents": r.total_cost_cents,
                "notes": r.notes,
                "stock_snapshot": r.stock_snapshot,
                "created_at": r.created_at.timestamp_millis(),
                "created_by_username": r.username,
            })
        })
        .collect();

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "items": items,
        "today_total_cents": today_total_cents,
        "today_date": today_wib.format("%Y-%m-%d").to_string(),
    })))
}

#[delete("/admin/daily-purchases/{id}")]
pub async fn delete_daily_purchase(
    user: AuthUser,
    pool: web::Data<PgPool>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let id = path.into_inner();
    let res = sqlx::query("DELETE FROM daily_purchase_logs WHERE id = $1")
        .bind(id)
        .execute(pool.get_ref())
        .await?;
    if res.rows_affected() == 0 {
        return Err(AppError::NotFound("Catatan belanja harian tidak ditemukan".into()));
    }
    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize)]
pub struct ToggleStockTrackingReq {
    pub kind: String, // "menu" | "addon"
    pub id: Uuid,
    pub tracked: bool,
}

#[patch("/admin/stock/tracking")]
pub async fn update_stock_tracking(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<ToggleStockTrackingReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;

    if !matches!(body.kind.as_str(), "menu" | "addon") {
        return Err(AppError::BadRequest("Tipe item harus menu atau addon".into()));
    }

    if body.kind == "addon" {
        let shared: Option<Option<String>> =
            sqlx::query_scalar("SELECT shared_stock_role FROM addons WHERE id = $1")
                .bind(body.id)
                .fetch_optional(pool.get_ref())
                .await?;
        match shared {
            None => return Err(AppError::NotFound("Add-on tidak ditemukan".into())),
            Some(Some(_)) => {
                return Err(AppError::BadRequest(
                    "Add-on dengan stok bersama (Nasi/Telur) mengikuti stok menu utama".into(),
                ));
            }
            Some(None) => {}
        }
    }

    let sql = match (body.kind.as_str(), body.tracked) {
        ("menu", true) => {
            "UPDATE menu_items
             SET track_daily_stock = TRUE,
                 stock = COALESCE(stock, 0),
                 available = CASE WHEN COALESCE(stock, 0) <= 0 THEN FALSE WHEN sold_out_auto THEN TRUE ELSE available END,
                 sold_out_auto = CASE WHEN COALESCE(stock, 0) <= 0 THEN TRUE ELSE FALSE END
             WHERE id = $1"
        }
        ("menu", false) => {
            "UPDATE menu_items
             SET track_daily_stock = FALSE,
                 stock = NULL,
                 available = CASE WHEN sold_out_auto THEN TRUE ELSE available END,
                 sold_out_auto = FALSE
             WHERE id = $1"
        }
        ("addon", true) => {
            "UPDATE addons
             SET track_daily_stock = TRUE,
                 stock = COALESCE(stock, 0),
                 available = CASE WHEN COALESCE(stock, 0) <= 0 THEN FALSE WHEN sold_out_auto THEN TRUE ELSE available END,
                 sold_out_auto = CASE WHEN COALESCE(stock, 0) <= 0 THEN TRUE ELSE FALSE END
             WHERE id = $1"
        }
        ("addon", false) => {
            "UPDATE addons
             SET track_daily_stock = FALSE,
                 stock = NULL,
                 available = CASE WHEN sold_out_auto THEN TRUE ELSE available END,
                 sold_out_auto = FALSE
             WHERE id = $1"
        }
        _ => unreachable!(),
    };

    let res = sqlx::query(sql).bind(body.id).execute(pool.get_ref()).await?;
    if res.rows_affected() == 0 {
        return Err(AppError::NotFound("Item tidak ditemukan".into()));
    }

    hub.publish("stock.updated", serde_json::json!({})).await;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true, "tracked": body.tracked })))
}

// ============================================================
// DISPUTES
// ============================================================

#[derive(Deserialize)]
pub struct AdminDisputesQuery {
    pub status: Option<String>,
    #[serde(rename = "type")]
    pub kind: Option<String>,
    pub page: Option<i64>,
    pub per_page: Option<i64>,
}

#[derive(Serialize)]
pub struct AdminDisputeDto {
    pub id: Uuid,
    pub order_id: Uuid,
    pub order_ref: String,
    pub queue_number: i32,
    pub customer_name: String,
    pub order_total_cents: i32,
    pub pay_method: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub status: String,
    pub amount_cents: i32,
    pub reason: String,
    pub reason_label: String,
    pub description: String,
    pub proof_url: Option<String>,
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

#[get("/admin/disputes")]
pub async fn list_admin_disputes(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    query: web::Query<AdminDisputesQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    let page = query.page.unwrap_or(1).max(1);
    let per_page = query.per_page.unwrap_or(50).clamp(1, 200);
    let offset = (page - 1) * per_page;

    let mut qb = QueryBuilder::new(
        r#"
        SELECT d.id, d.order_id, o.ref AS order_ref, o.queue_number, o.customer_name, o.total_cents AS order_total_cents,
               o.pay_method::text AS pay_method, d.type::text AS kind, d.status::text AS status, d.amount_cents,
               d.reason, d.reason_label, d.description, d.proof_object_key, d.photo_keys,
               d.refund_amount_cents, d.resolution_note, d.reviewed_at, d.resolved_at,
               d.sent_at, d.received_at, d.received_auto, d.created_at, d.updated_at
        FROM disputes d
        JOIN orders o ON o.id = d.order_id
        WHERE 1=1
        "#,
    );

    if let Some(ref s) = query.status {
        let statuses: Vec<String> = s
            .split(',')
            .map(|v| v.trim().to_string())
            .filter(|v| matches!(v.as_str(), "open" | "reviewing" | "approved" | "resolved" | "rejected"))
            .collect();
        if !statuses.is_empty() {
            qb.push(" AND d.status::text = ANY(");
            qb.push_bind(statuses);
            qb.push(")");
        }
    }
    if let Some(ref t) = query.kind {
        if matches!(t.as_str(), "complain" | "refund") {
            qb.push(" AND d.type::text = ");
            qb.push_bind(t.clone());
        }
    }

    qb.push(" ORDER BY d.updated_at DESC LIMIT ");
    qb.push_bind(per_page);
    qb.push(" OFFSET ");
    qb.push_bind(offset);

    #[derive(sqlx::FromRow)]
    struct AdminDisputeRow {
        id: Uuid,
        order_id: Uuid,
        order_ref: String,
        queue_number: i32,
        customer_name: String,
        order_total_cents: i32,
        pay_method: String,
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

    let rows: Vec<AdminDisputeRow> = qb.build_query_as().fetch_all(pool.get_ref()).await?;

    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        let mut keys: Vec<String> = Vec::new();
        if let Some(arr) = r.photo_keys.as_array() {
            for v in arr {
                if let Some(s) = v.as_str() {
                    if !s.is_empty() {
                        keys.push(s.to_string());
                    }
                }
            }
        }
        if keys.is_empty() {
            if let Some(k) = r.proof_object_key.as_deref() {
                if !k.is_empty() {
                    keys.push(k.to_string());
                }
            }
        }
        let mut photo_urls = Vec::with_capacity(keys.len());
        for k in keys {
            if let Ok(u) = r2.presign_get(&k).await {
                photo_urls.push(u);
            }
        }
        let proof_url = photo_urls.first().cloned();

        items.push(AdminDisputeDto {
            id: r.id,
            order_id: r.order_id,
            order_ref: r.order_ref,
            queue_number: r.queue_number,
            customer_name: r.customer_name,
            order_total_cents: r.order_total_cents,
            pay_method: r.pay_method,
            kind: r.kind,
            status: r.status,
            amount_cents: r.amount_cents,
            reason: r.reason,
            reason_label: r.reason_label,
            description: r.description,
            proof_url,
            photo_urls,
            refund_amount_cents: r.refund_amount_cents,
            resolution_note: r.resolution_note,
            reviewed_at: r.reviewed_at.map(|d| d.timestamp_millis()),
            resolved_at: r.resolved_at.map(|d| d.timestamp_millis()),
            sent_at: r.sent_at.map(|d| d.timestamp_millis()),
            received_at: r.received_at.map(|d| d.timestamp_millis()),
            received_auto: r.received_auto,
            created_at: r.created_at.timestamp_millis(),
            updated_at: r.updated_at.timestamp_millis(),
        });
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "items": items,
        "total": items.len(),
        "page": page,
        "per_page": per_page,
    })))
}

#[derive(Deserialize)]
pub struct UpdateDisputeReq {
    pub status: String,
    pub refund_amount_cents: Option<i32>,
    pub resolution_note: Option<String>,
}

#[patch("/admin/disputes/{id}")]
pub async fn update_dispute(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
    body: web::Json<UpdateDisputeReq>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let dispute_id = path.into_inner();

    if !matches!(body.status.as_str(), "reviewing" | "approved" | "resolved" | "rejected") {
        return Err(AppError::BadRequest("Status sengketa tidak valid".into()));
    }

    let mut tx = pool.begin().await?;

    let existing = sqlx::query_as::<_, (Uuid, String, String, i32, Option<chrono::DateTime<Utc>>)>(
        "SELECT order_id, type::text, status::text, amount_cents, sent_at FROM disputes WHERE id = $1 FOR UPDATE",
    )
    .bind(dispute_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Sengketa tidak ditemukan".into()))?;

    let (order_id, kind, prev_status, claimed_amount, sent_at) = existing;
    if prev_status == "resolved" || prev_status == "rejected" {
        return Err(AppError::BadRequest("Sengketa sudah ditutup".into()));
    }

    // Refund approval goes to 'approved' (waiting payout confirmation) unless already approved & sent
    let target_status = if body.status == "resolved" && kind == "refund" && prev_status != "approved" {
        "approved".to_string()
    } else {
        body.status.clone()
    };

    if target_status == "resolved" && kind == "refund" && sent_at.is_none() {
        return Err(AppError::BadRequest(
            "Verifikasi dana dikirim terlebih dahulu sebelum menyelesaikan refund".into(),
        ));
    }

    let refund_amount = if (target_status == "approved" || target_status == "resolved") && kind == "refund" {
        body.refund_amount_cents.unwrap_or(claimed_amount).max(0)
    } else {
        0
    };

    let note_opt = body
        .resolution_note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    sqlx::query(
        "UPDATE disputes
         SET status = $2::dispute_status,
             refund_amount_cents = CASE WHEN $3 > 0 THEN $3 ELSE refund_amount_cents END,
             resolution_note = COALESCE($4, resolution_note),
             reviewed_at = CASE WHEN $2 = 'reviewing' AND reviewed_at IS NULL THEN NOW() ELSE reviewed_at END,
             resolved_at = CASE WHEN $2 IN ('resolved', 'rejected') THEN NOW() ELSE resolved_at END
         WHERE id = $1",
    )
    .bind(dispute_id)
    .bind(&target_status)
    .bind(refund_amount)
    .bind(note_opt)
    .execute(&mut *tx)
    .await?;

    let mut stock_restored = false;
    let mut order_cancelled = false;

    if (target_status == "approved" || target_status == "resolved") && kind == "refund" {
        let ord_state: Option<(String, bool)> =
            sqlx::query_as("SELECT status::text, canceled FROM orders WHERE id = $1 FOR UPDATE")
                .bind(order_id)
                .fetch_optional(&mut *tx)
                .await?;

        sqlx::query(
            "UPDATE orders
             SET refund_amount_cents = $2,
                 status = 'cancelled',
                 canceled = TRUE,
                 cancel_reason = COALESCE(NULLIF(cancel_reason, ''), 'Refund disetujui'),
                 canceled_at = COALESCE(canceled_at, NOW())
             WHERE id = $1",
        )
        .bind(order_id)
        .bind(refund_amount)
        .execute(&mut *tx)
        .await?;

        if let Some((ord_status, was_canceled)) = ord_state {
            if !was_canceled && ord_status != "cancelled" {
                order_cancelled = true;
                // Restore stock only if order had not started cooking ('waiting')
                if ord_status == "waiting" {
                    stock_restored = restore_order_stock_tx(&mut tx, order_id).await?;
                }
            }
        }

        if target_status == "approved" || target_status == "resolved" {
            reverse_order_commission_tx(&mut tx, order_id).await?;
        }
    }

    tx.commit().await?;

    hub.publish(
        "dispute.updated",
        serde_json::json!({
            "dispute_id": dispute_id,
            "order_id": order_id,
            "status": target_status,
        }),
    )
    .await;

    if order_cancelled {
        hub.publish(
            "order.cancelled",
            serde_json::json!({
                "order_id": order_id,
                "cancel_reason": "Refund disetujui",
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
    }

    if stock_restored {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "status": target_status,
        "refund_amount_cents": refund_amount,
    })))
}

#[post("/admin/disputes/{id}/mark-sent")]
pub async fn mark_dispute_sent(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_owner()?;
    let dispute_id = path.into_inner();

    let mut tx = pool.begin().await?;
    let order_id: Option<Uuid> = sqlx::query_scalar(
        "UPDATE disputes
         SET sent_at = COALESCE(sent_at, NOW())
         WHERE id = $1 AND type = 'refund' AND status = 'approved'
         RETURNING order_id",
    )
    .bind(dispute_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(order_id) = order_id else {
        return Err(AppError::BadRequest(
            "Refund tidak ditemukan atau belum dalam status Kirim Dana".into(),
        ));
    };

    reverse_order_commission_tx(&mut tx, order_id).await?;
    tx.commit().await?;

    hub.publish(
        "dispute.updated",
        serde_json::json!({
            "dispute_id": dispute_id,
            "order_id": order_id,
            "status": "approved",
        }),
    )
    .await;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "sent_at": Utc::now().timestamp_millis(),
    })))
}

#[post("/admin/disputes/{id}/complete-wa-refund")]
pub async fn complete_wa_refund(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let dispute_id = path.into_inner();

    let mut tx = pool.begin().await?;
    let row = sqlx::query_as::<_, (Uuid, String, String, String, i32)>(
        "SELECT order_id, type::text, status::text, reason, amount_cents
         FROM disputes WHERE id = $1 FOR UPDATE",
    )
    .bind(dispute_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Sengketa tidak ditemukan".into()))?;

    let (order_id, kind, status, reason, amount_cents) = row;
    if kind != "refund"
        || !matches!(
            reason.as_str(),
            "confirm_timeout" | "customer_cancel_15s" | "booking_cancel" | "store_cancel" | "late"
        )
    {
        return Err(AppError::BadRequest(
            "Aksi ini hanya untuk antrean refund via WhatsApp".into(),
        ));
    }
    if status == "resolved" || status == "rejected" {
        return Err(AppError::BadRequest("Refund ini sudah diselesaikan".into()));
    }

    let ord_state: Option<(String, bool)> =
        sqlx::query_as("SELECT status::text, canceled FROM orders WHERE id = $1 FOR UPDATE")
            .bind(order_id)
            .fetch_optional(&mut *tx)
            .await?;

    sqlx::query(
        "UPDATE disputes
         SET status = 'resolved',
             refund_amount_cents = CASE WHEN refund_amount_cents > 0 THEN refund_amount_cents ELSE $2 END,
             sent_at = COALESCE(sent_at, NOW()),
             received_at = COALESCE(received_at, NOW()),
             resolved_at = NOW(),
             received_auto = FALSE
         WHERE id = $1",
    )
    .bind(dispute_id)
    .bind(amount_cents)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "UPDATE orders
         SET refund_amount_cents = CASE WHEN refund_amount_cents > 0 THEN refund_amount_cents ELSE $2 END,
             status = 'cancelled',
             canceled = TRUE,
             cancel_reason = COALESCE(NULLIF(cancel_reason, ''), 'Refund selesai diproses via WhatsApp'),
             canceled_at = COALESCE(canceled_at, NOW())
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(amount_cents)
    .execute(&mut *tx)
    .await?;

    let mut order_cancelled = false;
    let mut stock_restored = false;
    if let Some((ord_status, was_canceled)) = ord_state {
        if !was_canceled && ord_status != "cancelled" {
            order_cancelled = true;
            if ord_status == "waiting" {
                stock_restored = restore_order_stock_tx(&mut tx, order_id).await?;
            }
        }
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

    if order_cancelled {
        hub.publish(
            "order.cancelled",
            serde_json::json!({
                "order_id": order_id,
                "cancel_reason": "Refund selesai diproses via WhatsApp",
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
    }

    if stock_restored {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "status": "resolved",
        "resolved_at": Utc::now().timestamp_millis(),
    })))
}

// ============================================================
// REVIEWS
// ============================================================

#[derive(Deserialize)]
pub struct AdminReviewsQuery {
    pub rating: Option<i32>,
    pub status: Option<String>,
    pub page: Option<i64>,
    pub per_page: Option<i64>,
}

#[get("/admin/reviews")]
pub async fn list_admin_reviews(
    user: AuthUser,
    pool: web::Data<PgPool>,
    query: web::Query<AdminReviewsQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    let page = query.page.unwrap_or(1).max(1);
    let per_page = query.per_page.unwrap_or(50).clamp(1, 200);
    let offset = (page - 1) * per_page;

    let mut qb = QueryBuilder::new(
        r#"
        SELECT r.id, r.order_id, o.ref AS order_ref, o.queue_number, o.customer_name,
               r.rating, r.comment, r.menu_ratings, r.status, r.featured,
               r.reply, r.replied_at, r.created_at
        FROM reviews r
        JOIN orders o ON o.id = r.order_id
        WHERE 1=1
        "#,
    );

    if let Some(rating) = query.rating {
        if (1..=5).contains(&rating) {
            qb.push(" AND r.rating = ");
            qb.push_bind(rating);
        }
    }
    if let Some(ref status) = query.status {
        if matches!(status.as_str(), "pending" | "published" | "hidden") {
            qb.push(" AND r.status = ");
            qb.push_bind(status.clone());
        }
    }

    qb.push(" ORDER BY r.created_at DESC LIMIT ");
    qb.push_bind(per_page);
    qb.push(" OFFSET ");
    qb.push_bind(offset);

    #[derive(sqlx::FromRow)]
    struct AdminReviewRow {
        id: Uuid,
        order_id: Uuid,
        order_ref: String,
        queue_number: i32,
        customer_name: String,
        rating: i32,
        comment: String,
        menu_ratings: serde_json::Value,
        status: String,
        featured: bool,
        reply: Option<String>,
        replied_at: Option<chrono::DateTime<Utc>>,
        created_at: chrono::DateTime<Utc>,
    }

    let rows: Vec<AdminReviewRow> = qb.build_query_as().fetch_all(pool.get_ref()).await?;

    let dist_rows = sqlx::query_as::<_, (i32, i64)>(
        "SELECT rating, COUNT(*)::bigint FROM reviews GROUP BY rating",
    )
    .fetch_all(pool.get_ref())
    .await?;

    let (published_count, pending_count, hidden_count): (i64, i64, i64) = sqlx::query_as(
        "SELECT
            COUNT(*) FILTER (WHERE status = 'published')::bigint,
            COUNT(*) FILTER (WHERE status = 'pending')::bigint,
            COUNT(*) FILTER (WHERE status = 'hidden')::bigint
         FROM reviews",
    )
    .fetch_one(pool.get_ref())
    .await?;

    let mut total_reviews: i64 = 0;
    let mut sum_ratings: i64 = 0;
    let mut dist = serde_json::Map::new();
    for star in 1..=5 {
        dist.insert(star.to_string(), serde_json::json!(0));
    }
    for (star, count) in dist_rows {
        total_reviews += count;
        sum_ratings += (star as i64) * count;
        dist.insert(star.to_string(), serde_json::json!(count));
    }
    let avg_rating = if total_reviews > 0 {
        (sum_ratings as f64) / (total_reviews as f64)
    } else {
        0.0
    };

    let items: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|r| {
            serde_json::json!({
                "id": r.id,
                "order_id": r.order_id,
                "order_ref": r.order_ref,
                "queue_number": r.queue_number,
                "customer_name": r.customer_name,
                "rating": r.rating,
                "comment": r.comment,
                "menu_ratings": r.menu_ratings,
                "status": r.status,
                "featured": r.featured,
                "reply": r.reply,
                "replied_at": r.replied_at.map(|d| d.timestamp_millis()),
                "created_at": r.created_at.timestamp_millis(),
            })
        })
        .collect();

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "items": items,
        "total": total_reviews,
        "published_count": published_count,
        "pending_count": pending_count,
        "hidden_count": hidden_count,
        "avg_rating": (avg_rating * 10.0).round() / 10.0,
        "distribution": dist,
        "page": page,
        "per_page": per_page,
    })))
}

#[derive(Deserialize)]
pub struct UpdateReviewReq {
    pub status: Option<String>,
    pub featured: Option<bool>,
    pub reply: Option<String>,
}

#[patch("/admin/reviews/{id}")]
pub async fn update_review(
    user: AuthUser,
    pool: web::Data<PgPool>,
    path: web::Path<Uuid>,
    body: web::Json<UpdateReviewReq>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let review_id = path.into_inner();

    if let Some(ref s) = body.status {
        if !matches!(s.as_str(), "pending" | "published" | "hidden") {
            return Err(AppError::BadRequest("Status ulasan tidak valid".into()));
        }
    }

    let reply_val = body
        .reply
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let res = sqlx::query(
        "UPDATE reviews
         SET status = COALESCE($2, status),
             featured = COALESCE($3, featured),
             reply = COALESCE($4, reply),
             replied_at = CASE WHEN $4 IS NOT NULL THEN NOW() ELSE replied_at END
         WHERE id = $1",
    )
    .bind(review_id)
    .bind(body.status.as_deref())
    .bind(body.featured)
    .bind(reply_val)
    .execute(pool.get_ref())
    .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::NotFound("Ulasan tidak ditemukan".into()));
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize, Default)]
pub struct DeleteReviewReq {
    pub suspend_days: Option<i32>,
    pub reason: Option<String>,
}

#[delete("/admin/reviews/{id}")]
pub async fn delete_review_and_suspend(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    path: web::Path<Uuid>,
    body: Option<web::Json<DeleteReviewReq>>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let review_id = path.into_inner();
    let payload = body.map(|b| b.into_inner()).unwrap_or_default();

    let mut tx = pool.begin().await?;
    let row: Option<(Uuid, Option<String>)> = sqlx::query_as(
        "SELECT r.order_id, o.browser_id
         FROM reviews r
         JOIN orders o ON o.id = r.order_id
         WHERE r.id = $1
         FOR UPDATE OF r",
    )
    .bind(review_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((_order_id, browser_id)) = row else {
        return Err(AppError::NotFound("Ulasan tidak ditemukan".into()));
    };

    sqlx::query("DELETE FROM reviews WHERE id = $1")
        .bind(review_id)
        .execute(&mut *tx)
        .await?;

    let suspend_days = payload.suspend_days.unwrap_or(0).clamp(0, 3650);
    let reason = payload
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Pelanggaran etika ulasan / spam / kata kasar (S&K Pasal 7)");

    let mut suspended_until_ms: Option<i64> = None;
    if suspend_days > 0 {
        if let Some(ref bid) = browser_id {
            let until = Utc::now() + Duration::days(suspend_days as i64);
            apply_browser_suspend_tx(&mut tx, bid, "review_abuse", until, reason).await?;
            suspended_until_ms = Some(until.timestamp_millis());
        }
    }

    tx.commit().await?;

    hub.publish(
        "review.deleted",
        serde_json::json!({ "review_id": review_id }),
    )
    .await;

    if let (Some(bid), Some(until_ms)) = (browser_id.as_ref(), suspended_until_ms) {
        hub.publish(
            "customer.suspended",
            serde_json::json!({
                "browser_id": bid,
                "suspended_until": until_ms,
                "suspend_category": "review_abuse",
                "suspend_reason": reason,
            }),
        )
        .await;
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "deleted": true,
        "browser_suspended": suspended_until_ms.is_some(),
        "suspended_until": suspended_until_ms,
    })))
}

// ============================================================
// BROWSER SUSPEND MANAGEMENT (STAFF & TESTING)
// ============================================================

#[get("/admin/suspends")]
pub async fn list_admin_suspends(
    req: HttpRequest,
    user: AuthUser,
    pool: web::Data<PgPool>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let current_bid = extract_browser_id(&req);

    #[derive(sqlx::FromRow, Serialize)]
    struct Row {
        browser_id: String,
        fictitious_order_count: i32,
        unpaid_cancel_count: i32,
        suspended_until: Option<i64>,
        suspend_category: Option<String>,
        suspend_reason: Option<String>,
    }

    let rows = sqlx::query_as::<_, Row>(
        r#"
        SELECT browser_id,
               fictitious_order_count,
               unpaid_cancel_count,
               (EXTRACT(EPOCH FROM suspended_until) * 1000)::bigint AS suspended_until,
               suspend_category,
               suspend_reason
        FROM browser_suspends
        WHERE suspended_until IS NOT NULL AND suspended_until > NOW()
        ORDER BY updated_at DESC
        LIMIT 50
        "#,
    )
    .fetch_all(pool.get_ref())
    .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "current_browser_id": current_bid,
        "items": rows,
    })))
}

#[derive(Deserialize, Default)]
pub struct ResetSuspendReq {
    pub browser_id: Option<String>,
    #[serde(default)]
    pub all: bool,
}

#[post("/admin/suspends/reset")]
pub async fn reset_admin_suspend(
    req: HttpRequest,
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: Option<web::Json<ResetSuspendReq>>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;
    let payload = body.map(|b| b.into_inner()).unwrap_or_default();
    let target_bid = payload
        .browser_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| extract_browser_id(&req));

    if payload.all || target_bid.is_none() {
        sqlx::query(
            "UPDATE browser_suspends
             SET fictitious_order_count = 0,
                 unpaid_cancel_date = NULL,
                 unpaid_cancel_count = 0,
                 suspended_until = NULL,
                 suspend_category = NULL,
                 suspend_reason = NULL,
                 updated_at = NOW()",
        )
        .execute(pool.get_ref())
        .await?;
        hub.publish("customer.unsuspended", serde_json::json!({ "all": true }))
            .await;
    } else if let Some(ref bid) = target_bid {
        sqlx::query(
            "UPDATE browser_suspends
             SET fictitious_order_count = 0,
                 unpaid_cancel_date = NULL,
                 unpaid_cancel_count = 0,
                 suspended_until = NULL,
                 suspend_category = NULL,
                 suspend_reason = NULL,
                 updated_at = NOW()
             WHERE browser_id = $1",
        )
        .bind(bid)
        .execute(pool.get_ref())
        .await?;
        hub.publish(
            "customer.unsuspended",
            serde_json::json!({ "browser_id": bid }),
        )
        .await;
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

// ============================================================
// ANALYTICS
// ============================================================

#[derive(Deserialize)]
pub struct AnalyticsQuery {
    #[serde(default = "default_today")]
    pub period: String,
}

fn default_today() -> String {
    "today".to_string()
}

#[derive(Serialize)]
pub struct BucketDto {
    pub id: String,
    pub label: String,
    pub full_label: String,
    pub revenue_cents: Option<i64>,
    pub hpp_cents: i64,
    pub profit_cents: Option<i64>,
    pub orders: i64,
    pub transactions: i64,
}

#[derive(Serialize)]
pub struct TopMenuDto {
    pub menu_item_id: Option<Uuid>,
    pub name: String,
    pub category: String,
    pub qty: i64,
    pub revenue_cents: i64,
    pub profit_cents: i64,
}

#[get("/admin/analytics")]
pub async fn get_admin_analytics(
    user: AuthUser,
    pool: web::Data<PgPool>,
    query: web::Query<AnalyticsQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_staff()?;

    let now_wib = Utc::now() + Duration::hours(7);
    let today = now_wib.date_naive();
    let current_hour = now_wib.hour() as i32;

    let active_profit_mode: String = sqlx::query_scalar("SELECT profit_mode FROM store_config LIMIT 1")
        .fetch_one(pool.get_ref())
        .await?;

    let (start_date, prev_start, prev_end, is_today) = match query.period.as_str() {
        "7d" => (
            today - Duration::days(6),
            today - Duration::days(13),
            today - Duration::days(7),
            false,
        ),
        "month" | "30d" => {
            let month_start = NaiveDate::from_ymd_opt(today.year(), today.month(), 1).unwrap_or(today);
            let prev_month_end = month_start - Duration::days(1);
            let prev_month_start =
                NaiveDate::from_ymd_opt(prev_month_end.year(), prev_month_end.month(), 1)
                    .unwrap_or(prev_month_end);
            let prev_span_end = (prev_month_start + Duration::days((today - month_start).num_days())).min(prev_month_end);
            (month_start, prev_month_start, prev_span_end, false)
        }
        _ => (
            today,
            today - Duration::days(1),
            today - Duration::days(1),
            true,
        ),
    };

    let (rev_gross, cogs_hpp, refund_sum, paid_tx_count, completed, pos_cnt, qr_cnt, cogs_cnt, dp_cnt): (i64, i64, i64, i64, i64, i64, i64, i64, i64) =
        sqlx::query_as(
            r#"
            SELECT
                COALESCE(SUM(CASE WHEN o.refund_amount_cents > 0 THEN o.total_cents ELSE o.total_cents - o.platform_fee_cents END) FILTER (WHERE o.canceled = FALSE AND o.status != 'cancelled' AND (o.payment_status = 'paid' OR o.status = 'done')), 0)::bigint,
                COALESCE(SUM(line_hpp.hpp) FILTER (WHERE o.canceled = FALSE AND o.status != 'cancelled' AND (o.payment_status = 'paid' OR o.status = 'done') AND o.profit_mode = 'COGS'), 0)::bigint,
                COALESCE(SUM(o.refund_amount_cents) FILTER (WHERE o.canceled = FALSE AND o.status != 'cancelled' AND (o.payment_status = 'paid' OR o.status = 'done')), 0)::bigint,
                COUNT(*) FILTER (WHERE o.canceled = FALSE AND o.status != 'cancelled' AND (o.payment_status = 'paid' OR o.status = 'done'))::bigint,
                COUNT(*) FILTER (WHERE o.canceled = FALSE AND o.status = 'done')::bigint,
                COUNT(*) FILTER (WHERE o.canceled = FALSE AND o.status = 'done' AND o.source = 'pos')::bigint,
                COUNT(*) FILTER (WHERE o.canceled = FALSE AND o.status = 'done' AND o.source = 'qr')::bigint,
                COUNT(*) FILTER (WHERE o.canceled = FALSE AND o.status != 'cancelled' AND (o.payment_status = 'paid' OR o.status = 'done') AND o.profit_mode = 'COGS')::bigint,
                COUNT(*) FILTER (WHERE o.canceled = FALSE AND o.status != 'cancelled' AND (o.payment_status = 'paid' OR o.status = 'done') AND o.profit_mode = 'DAILY_PURCHASE')::bigint
            FROM orders o
            LEFT JOIN LATERAL (
                SELECT COALESCE(SUM(ol.hpp_cents * ol.qty), 0) AS hpp
                FROM order_lines ol WHERE ol.order_id = o.id
            ) line_hpp ON TRUE
            WHERE (o.created_at AT TIME ZONE 'Asia/Jakarta')::date BETWEEN $1 AND $2
            "#,
        )
        .bind(start_date)
        .bind(today)
        .fetch_one(pool.get_ref())
        .await?;

    let dp_cost: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(total_cost_cents), 0)::bigint FROM daily_purchase_logs WHERE purchase_date BETWEEN $1 AND $2",
    )
    .bind(start_date)
    .bind(today)
    .fetch_one(pool.get_ref())
    .await?;

    let rev = rev_gross - refund_sum;
    let total_cost = cogs_hpp + dp_cost;
    let profit = rev - total_cost;
    let margin_pct = if rev > 0 {
        ((profit as f64 / rev as f64) * 100.0).round() as i64
    } else {
        0
    };

    let (prev_rev_gross, prev_cogs_hpp, prev_refund): (i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            COALESCE(SUM(CASE WHEN o.refund_amount_cents > 0 THEN o.total_cents ELSE o.total_cents - o.platform_fee_cents END), 0)::bigint,
            COALESCE(SUM(line_hpp.hpp) FILTER (WHERE o.profit_mode = 'COGS'), 0)::bigint,
            COALESCE(SUM(o.refund_amount_cents), 0)::bigint
        FROM orders o
        LEFT JOIN LATERAL (
            SELECT COALESCE(SUM(ol.hpp_cents * ol.qty), 0) AS hpp
            FROM order_lines ol WHERE ol.order_id = o.id
        ) line_hpp ON TRUE
        WHERE o.canceled = FALSE
          AND o.status != 'cancelled'
          AND (o.payment_status = 'paid' OR o.status = 'done')
          AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date BETWEEN $1 AND $2
        "#,
    )
    .bind(prev_start)
    .bind(prev_end)
    .fetch_one(pool.get_ref())
    .await?;

    let prev_dp_cost: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(total_cost_cents), 0)::bigint FROM daily_purchase_logs WHERE purchase_date BETWEEN $1 AND $2",
    )
    .bind(prev_start)
    .bind(prev_end)
    .fetch_one(pool.get_ref())
    .await?;

    let prev_rev = prev_rev_gross - prev_refund;
    let prev_profit = prev_rev - prev_cogs_hpp - prev_dp_cost;

    let pending_verify_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM orders
         WHERE status = 'waiting'
           AND payment_status = 'claimed'
           AND (created_at AT TIME ZONE 'Asia/Jakarta')::date = $1",
    )
    .bind(today)
    .fetch_one(pool.get_ref())
    .await?;

    let buckets = if is_today {
        let rows = sqlx::query_as::<_, (i32, i64, i64, i64, i64, i64)>(
            r#"
            SELECT
                LEAST(23, GREATEST(7, EXTRACT(HOUR FROM (o.created_at AT TIME ZONE 'Asia/Jakarta'))::int)) AS hr,
                COALESCE(SUM(CASE WHEN o.refund_amount_cents > 0 THEN o.total_cents ELSE o.total_cents - o.platform_fee_cents END) FILTER (WHERE o.payment_status = 'paid' OR o.status = 'done'), 0)::bigint,
                COALESCE(SUM(line_hpp.hpp) FILTER (WHERE (o.payment_status = 'paid' OR o.status = 'done') AND o.profit_mode = 'COGS'), 0)::bigint,
                COALESCE(SUM(o.refund_amount_cents) FILTER (WHERE o.payment_status = 'paid' OR o.status = 'done'), 0)::bigint,
                COUNT(*) FILTER (WHERE o.status = 'done')::bigint,
                COUNT(*) FILTER (WHERE o.payment_status = 'paid' OR o.status = 'done')::bigint
            FROM orders o
            LEFT JOIN LATERAL (
                SELECT COALESCE(SUM(ol.hpp_cents * ol.qty), 0) AS hpp
                FROM order_lines ol WHERE ol.order_id = o.id
            ) line_hpp ON TRUE
            WHERE o.canceled = FALSE
              AND o.status != 'cancelled'
              AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date = $1
            GROUP BY hr
            ORDER BY hr
            "#,
        )
        .bind(today)
        .fetch_all(pool.get_ref())
        .await?;

        let mut map: HashMap<i32, (i64, i64, i64, i64, i64)> = HashMap::new();
        let mut latest_paid_hr: Option<i32> = None;
        for (hr, r, h, rf, ord_c, tx_c) in rows {
            if tx_c > 0 {
                latest_paid_hr = Some(latest_paid_hr.map_or(hr, |m| m.max(hr)));
            }
            map.insert(hr, (r, h, rf, ord_c, tx_c));
        }

        let end_hour = latest_paid_hr.unwrap_or(12).max(12);
        let cutoff = if current_hour >= end_hour {
            end_hour
        } else if current_hour >= 7 {
            current_hour.max(latest_paid_hr.unwrap_or(current_hour))
        } else if let Some(lh) = latest_paid_hr {
            lh.max(8)
        } else {
            end_hour
        };

        let is_daily_purchase_today = (active_profit_mode == "DAILY_PURCHASE" || dp_cnt > 0 || dp_cost > 0) && cogs_cnt == 0;

        (7..=end_hour)
            .map(|hr| {
                let (r, h, rf, ord_c, tx_c) = map.get(&hr).copied().unwrap_or((0, 0, 0, 0, 0));
                let future = hr > cutoff;
                let lbl = format!("{hr:02}.00");
                BucketDto {
                    id: format!("h-{hr}"),
                    label: lbl.clone(),
                    full_label: format!("Pukul {lbl}"),
                    revenue_cents: if future { None } else { Some(r - rf) },
                    hpp_cents: h,
                    profit_cents: if future || is_daily_purchase_today {
                        None
                    } else {
                        Some(r - h - rf)
                    },
                    orders: ord_c,
                    transactions: tx_c,
                }
            })
            .collect::<Vec<_>>()
    } else {
        let rows = sqlx::query_as::<_, (NaiveDate, i64, i64, i64, i64, i64)>(
            r#"
            SELECT
                (o.created_at AT TIME ZONE 'Asia/Jakarta')::date AS dt,
                COALESCE(SUM(CASE WHEN o.refund_amount_cents > 0 THEN o.total_cents ELSE o.total_cents - o.platform_fee_cents END) FILTER (WHERE o.payment_status = 'paid' OR o.status = 'done'), 0)::bigint,
                COALESCE(SUM(line_hpp.hpp) FILTER (WHERE (o.payment_status = 'paid' OR o.status = 'done') AND o.profit_mode = 'COGS'), 0)::bigint,
                COALESCE(SUM(o.refund_amount_cents) FILTER (WHERE o.payment_status = 'paid' OR o.status = 'done'), 0)::bigint,
                COUNT(*) FILTER (WHERE o.status = 'done')::bigint,
                COUNT(*) FILTER (WHERE o.payment_status = 'paid' OR o.status = 'done')::bigint
            FROM orders o
            LEFT JOIN LATERAL (
                SELECT COALESCE(SUM(ol.hpp_cents * ol.qty), 0) AS hpp
                FROM order_lines ol WHERE ol.order_id = o.id
            ) line_hpp ON TRUE
            WHERE o.canceled = FALSE
              AND o.status != 'cancelled'
              AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date BETWEEN $1 AND $2
            GROUP BY dt
            ORDER BY dt
            "#,
        )
        .bind(start_date)
        .bind(today)
        .fetch_all(pool.get_ref())
        .await?;

        let dp_rows = sqlx::query_as::<_, (NaiveDate, i64)>(
            "SELECT purchase_date, COALESCE(SUM(total_cost_cents), 0)::bigint
             FROM daily_purchase_logs
             WHERE purchase_date BETWEEN $1 AND $2
             GROUP BY purchase_date",
        )
        .bind(start_date)
        .bind(today)
        .fetch_all(pool.get_ref())
        .await?;

        let mut map: HashMap<NaiveDate, (i64, i64, i64, i64, i64)> = HashMap::new();
        for (dt, r, h, rf, ord_c, tx_c) in rows {
            map.insert(dt, (r, h, rf, ord_c, tx_c));
        }
        let mut dp_map: HashMap<NaiveDate, i64> = HashMap::new();
        for (dt, c) in dp_rows {
            dp_map.insert(dt, c);
        }

        let mut out = Vec::new();
        let mut cursor = start_date;
        let is_7d = query.period == "7d";
        while cursor <= today {
            let (r, h, rf, ord_c, tx_c) = map.get(&cursor).copied().unwrap_or((0, 0, 0, 0, 0));
            let dp_day = dp_map.get(&cursor).copied().unwrap_or(0);
            let day_cost = h + dp_day;
            let label = if is_7d {
                let wd = match cursor.weekday() {
                    chrono::Weekday::Mon => "Sen",
                    chrono::Weekday::Tue => "Sel",
                    chrono::Weekday::Wed => "Rab",
                    chrono::Weekday::Thu => "Kam",
                    chrono::Weekday::Fri => "Jum",
                    chrono::Weekday::Sat => "Sab",
                    chrono::Weekday::Sun => "Min",
                };
                format!("{wd} {}", cursor.day())
            } else {
                cursor.day().to_string()
            };
            out.push(BucketDto {
                id: cursor.format("%Y-%m-%d").to_string(),
                label,
                full_label: cursor.format("%d %b %Y").to_string(),
                revenue_cents: Some(r - rf),
                hpp_cents: day_cost,
                profit_cents: Some(r - rf - day_cost),
                orders: ord_c,
                transactions: tx_c,
            });
            cursor += Duration::days(1);
        }
        out
    };

    let top_rows = sqlx::query_as::<_, (Option<Uuid>, String, Option<String>, i64, i64, i64)>(
        r#"
        SELECT
            m.id,
            ol.name,
            c.label,
            SUM(ol.qty)::bigint AS total_qty,
            SUM(ol.price_cents * ol.qty)::bigint AS total_rev,
            COALESCE(SUM(CASE WHEN o.profit_mode = 'COGS' THEN (ol.price_cents - ol.hpp_cents) * ol.qty ELSE 0 END), 0)::bigint AS total_profit
        FROM order_lines ol
        JOIN orders o ON o.id = ol.order_id
        LEFT JOIN menu_items m ON m.slug = SPLIT_PART(ol.variant_key, '+', 1)
        LEFT JOIN categories c ON c.id = m.category_id
        WHERE o.canceled = FALSE
          AND o.status != 'cancelled'
          AND (o.payment_status = 'paid' OR o.status = 'done')
          AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date BETWEEN $1 AND $2
        GROUP BY m.id, ol.name, c.label
        ORDER BY total_qty DESC, total_rev DESC
        LIMIT 6
        "#,
    )
    .bind(start_date)
    .bind(today)
    .fetch_all(pool.get_ref())
    .await?;

    let top_menus: Vec<TopMenuDto> = top_rows
        .into_iter()
        .map(|(mid, name, cat, qty, rev_c, prof_c)| TopMenuDto {
            menu_item_id: mid,
            name,
            category: cat.unwrap_or_else(|| "Menu".to_string()),
            qty,
            revenue_cents: rev_c,
            profit_cents: prof_c,
        })
        .collect();

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "profit_mode": active_profit_mode,
        "revenue_cents": rev,
        "hpp_cents": total_cost,
        "cogs_cost_cents": cogs_hpp,
        "daily_purchase_cost_cents": dp_cost,
        "cogs_orders_count": cogs_cnt,
        "daily_purchase_orders_count": dp_cnt,
        "profit_cents": profit,
        "margin_pct": margin_pct,
        "completed_orders": completed,
        "live_paid_count": paid_tx_count,
        "pos_orders": pos_cnt,
        "qr_orders": qr_cnt,
        "pending_verify_count": pending_verify_count,
        "prev_revenue_cents": if is_today { serde_json::Value::Null } else { serde_json::json!(prev_rev) },
        "prev_profit_cents": if is_today { serde_json::Value::Null } else { serde_json::json!(prev_profit) },
        "buckets": buckets,
        "top_menus": top_menus,
    })))
}

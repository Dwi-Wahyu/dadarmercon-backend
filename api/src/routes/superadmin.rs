use crate::error::AppError;
use crate::routes::orders::UploadUrlReq;
use crate::services::auth::AuthUser;
use crate::services::cron::run_daily_billing_if_due;
use crate::services::r2::{R2Service, UploadContext};
use crate::services::redis_ws::RealtimeHub;
use crate::services::suspend::{
    apply_browser_suspend_tx, extract_browser_id, load_suspend_policy, SuspendPolicyDto,
};
use actix_web::{get, patch, post, web, HttpRequest, HttpResponse};
use chrono::{Duration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, QueryBuilder};
use uuid::Uuid;

#[derive(Deserialize)]
pub struct SuperadminAnalyticsQuery {
    #[serde(default = "default_30d")]
    pub period: String,
}

fn default_30d() -> String {
    "30d".to_string()
}

pub const FIXED_FEE_PER_QTY: i32 = 500;
pub const FIXED_FREE_THRESHOLD_QTY: i32 = 5;

#[get("/superadmin/analytics")]
pub async fn get_superadmin_analytics(
    user: AuthUser,
    pool: web::Data<PgPool>,
    query: web::Query<SuperadminAnalyticsQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;

    let now_wib = Utc::now() + Duration::hours(7);
    let today = now_wib.date_naive();

    let lookback_days = match query.period.as_str() {
        "7d" => 6,
        "90d" => 89,
        _ => 29,
    };
    let start_date = today - Duration::days(lookback_days);

    let is_trial: bool = sqlx::query_scalar("SELECT is_trial FROM platform_config LIMIT 1")
        .fetch_one(pool.get_ref())
        .await?;
    let fee_per_qty = FIXED_FEE_PER_QTY;
    let free_threshold = FIXED_FREE_THRESHOLD_QTY;

    // Live calculation for today's unbilled done orders
    let today_orders = sqlx::query_as::<_, (Uuid, i64)>(
        r#"
        SELECT o.id, COALESCE(SUM(ol.qty), 0)::bigint AS total_qty
        FROM orders o
        JOIN order_lines ol ON ol.order_id = o.id
        WHERE (o.status = 'done' OR o.done_at IS NOT NULL)
          AND o.source = 'qr'
          AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date = $1
          AND o.billing_id IS NULL
        GROUP BY o.id
        "#,
    )
    .bind(today)
    .fetch_all(pool.get_ref())
    .await?;

    let today_verified_refund_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT DISTINCT order_id FROM disputes
         WHERE type = 'refund'
           AND sent_at IS NOT NULL
           AND status IN ('approved', 'resolved')
           AND (sent_at AT TIME ZONE 'Asia/Jakarta')::date <= $1",
    )
    .bind(today)
    .fetch_all(pool.get_ref())
    .await?;

    let mut today_simulated_fee: i64 = 0;
    let mut today_same_day_reversal: i64 = 0;
    for (oid, qty64) in &today_orders {
        let qty = *qty64 as i32;
        if qty <= free_threshold {
            let fee = (qty * fee_per_qty) as i64;
            today_simulated_fee += fee;
            if today_verified_refund_ids.contains(oid) {
                today_same_day_reversal += fee;
            }
        }
    }
    let today_effective_fee: i64 = if is_trial { 0 } else { today_simulated_fee };

    // Refund reversals verified (`sent_at IS NOT NULL`) for prior days' billings + same-day verified refunds
    let today_reversal: i64 = if is_trial {
        0
    } else {
        let prior_reversal: i64 = sqlx::query_scalar(
            r#"
            SELECT COALESCE(SUM(bli.fee_cents), 0)::bigint
            FROM disputes d
            JOIN billing_line_items bli ON bli.order_id = d.order_id
            JOIN weekly_billings orig_wb ON orig_wb.id = bli.billing_id
            WHERE d.type = 'refund'
              AND d.sent_at IS NOT NULL
              AND d.status IN ('approved', 'resolved')
              AND orig_wb.is_trial_waived = FALSE
              AND orig_wb.period_end < $1
              AND (d.sent_at AT TIME ZONE 'Asia/Jakarta')::date <= $1
              AND bli.is_reversed = FALSE
            "#,
        )
        .bind(today)
        .fetch_one(pool.get_ref())
        .await?;
        prior_reversal + today_same_day_reversal
    };

    // Outstanding billings (pending + overdue, excluding trial-waived)
    let (outstanding_fee, pending_count, overdue_count): (i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            COALESCE(SUM(net_fee_cents) FILTER (WHERE status IN ('pending', 'overdue') AND is_trial_waived = FALSE), 0)::bigint,
            COUNT(*) FILTER (WHERE status = 'pending' AND is_trial_waived = FALSE)::bigint,
            COUNT(*) FILTER (WHERE status = 'overdue' AND is_trial_waived = FALSE)::bigint
        FROM weekly_billings
        "#,
    )
    .fetch_one(pool.get_ref())
    .await?;

    // Accumulated totals across daily billings
    let (accumulated_gross, accumulated_reversal, accumulated_net, accumulated_simulated): (i64, i64, i64, i64) =
        sqlx::query_as(
            "SELECT
                COALESCE(SUM(gross_fee_cents), 0)::bigint,
                COALESCE(SUM(reversal_cents), 0)::bigint,
                COALESCE(SUM(net_fee_cents), 0)::bigint,
                COALESCE(SUM(simulated_fee_cents), 0)::bigint
             FROM weekly_billings",
        )
        .fetch_one(pool.get_ref())
        .await?;

    // Usage stats for orders in selected period
    let order_qtys: Vec<i64> = sqlx::query_scalar(
        r#"
        SELECT COALESCE(SUM(ol.qty), 0)::bigint
        FROM orders o
        JOIN order_lines ol ON ol.order_id = o.id
        WHERE o.status = 'done'
          AND o.source = 'qr'
          AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date BETWEEN $1 AND $2
        GROUP BY o.id
        "#,
    )
    .bind(start_date)
    .bind(today)
    .fetch_all(pool.get_ref())
    .await?;

    let total_orders = order_qtys.len() as i64;
    let sum_qty: i64 = order_qtys.iter().sum();
    let free_orders = order_qtys
        .iter()
        .filter(|&&q| (q as i32) > free_threshold)
        .count() as i64;
    let avg_qty_per_order = if total_orders > 0 {
        ((sum_qty as f64 / total_orders as f64) * 10.0).round() / 10.0
    } else {
        0.0
    };
    let free_orders_pct = if total_orders > 0 {
        ((free_orders as f64 / total_orders as f64) * 1000.0).round() / 10.0
    } else {
        0.0
    };

    let bucket_rows = sqlx::query_as::<_, (NaiveDate, NaiveDate, i32, i32, i32, String, bool, i32)>(
        r#"
        SELECT period_start, period_end, gross_fee_cents, reversal_cents, net_fee_cents,
               status::text, is_trial_waived, simulated_fee_cents
        FROM weekly_billings
        WHERE period_end >= $1
        ORDER BY period_start ASC
        "#,
    )
    .bind(start_date)
    .fetch_all(pool.get_ref())
    .await?;

    let mut weekly_buckets: Vec<serde_json::Value> = bucket_rows
        .into_iter()
        .map(|(ps, pe, gross, rev, net, st, waived, sim)| {
            serde_json::json!({
                "period_start": ps.format("%Y-%m-%d").to_string(),
                "period_end": pe.format("%Y-%m-%d").to_string(),
                "gross_fee_cents": gross,
                "reversal_cents": rev,
                "net_fee_cents": net,
                "status": st,
                "is_trial_waived": waived,
                "simulated_fee_cents": sim,
            })
        })
        .collect();

    let has_today = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM weekly_billings WHERE period_start = $1 AND period_end = $1)",
    )
    .bind(today)
    .fetch_one(pool.get_ref())
    .await?;
    if !has_today {
        weekly_buckets.push(serde_json::json!({
            "period_start": today.format("%Y-%m-%d").to_string(),
            "period_end": today.format("%Y-%m-%d").to_string(),
            "gross_fee_cents": today_effective_fee,
            "reversal_cents": today_reversal,
            "net_fee_cents": today_effective_fee - today_reversal,
            "status": "current",
            "is_trial_waived": is_trial,
            "simulated_fee_cents": today_simulated_fee,
        }));
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "is_trial": is_trial,
        "current_week_fee_cents": today_effective_fee,
        "current_week_simulated_fee_cents": today_simulated_fee,
        "current_week_reversal_cents": today_reversal,
        "outstanding_fee_cents": outstanding_fee,
        "pending_billings_count": pending_count,
        "overdue_billings_count": overdue_count,
        "total_orders": total_orders,
        "avg_qty_per_order": avg_qty_per_order,
        "free_orders_pct": free_orders_pct,
        "total_accumulated_fee_cents": accumulated_gross + today_effective_fee,
        "total_accumulated_simulated_cents": accumulated_simulated + today_simulated_fee,
        "total_accumulated_reversal_cents": accumulated_reversal + today_reversal,
        "total_accumulated_net_cents": accumulated_net + (today_effective_fee - today_reversal),
        "weekly_buckets": weekly_buckets,
    })))
}

#[derive(Deserialize)]
pub struct BillingListQuery {
    pub status: Option<String>,
    pub page: Option<i64>,
    pub per_page: Option<i64>,
}

#[derive(Serialize)]
pub struct BillingSummaryDto {
    pub id: Uuid,
    pub period_start: String,
    pub period_end: String,
    pub total_billed_orders: i64,
    pub total_billed_qty: i64,
    pub total_free_qty: i64,
    pub gross_fee_cents: i32,
    pub reversal_cents: i32,
    pub net_fee_cents: i32,
    pub is_trial_waived: bool,
    pub simulated_fee_cents: i32,
    pub status: String,
    pub paid_at: Option<i64>,
    pub proof_url: Option<String>,
    pub notes: Option<String>,
}

#[get("/superadmin/billing")]
pub async fn list_billing(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    query: web::Query<BillingListQuery>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;

    let page = query.page.unwrap_or(1).max(1);
    let per_page = query.per_page.unwrap_or(20).clamp(1, 100);
    let offset = (page - 1) * per_page;

    let mut count_qb = QueryBuilder::new("SELECT COUNT(*)::bigint FROM weekly_billings wb WHERE 1=1");
    let mut data_qb = QueryBuilder::new(
        r#"
        SELECT
            wb.id, wb.period_start, wb.period_end,
            wb.gross_fee_cents, wb.reversal_cents, wb.net_fee_cents,
            wb.status::text AS status, wb.paid_at, wb.proof_object_key, wb.notes,
            wb.is_trial_waived, wb.simulated_fee_cents,
            COALESCE((SELECT COUNT(*) FROM billing_line_items bli WHERE bli.billing_id = wb.id AND bli.is_free = FALSE), 0)::bigint AS total_billed_orders,
            COALESCE((SELECT SUM(bli.total_qty) FROM billing_line_items bli WHERE bli.billing_id = wb.id AND bli.is_free = FALSE), 0)::bigint AS total_billed_qty,
            COALESCE((SELECT SUM(bli.total_qty) FROM billing_line_items bli WHERE bli.billing_id = wb.id AND bli.is_free = TRUE), 0)::bigint AS total_free_qty
        FROM weekly_billings wb
        WHERE 1=1
        "#,
    );

    if let Some(ref s) = query.status {
        if matches!(s.as_str(), "pending" | "paid" | "overdue") {
            count_qb.push(" AND wb.status::text = ");
            count_qb.push_bind(s.clone());
            data_qb.push(" AND wb.status::text = ");
            data_qb.push_bind(s.clone());
        }
    }

    let total: i64 = count_qb.build_query_scalar().fetch_one(pool.get_ref()).await?;

    data_qb.push(" ORDER BY wb.period_start DESC LIMIT ");
    data_qb.push_bind(per_page);
    data_qb.push(" OFFSET ");
    data_qb.push_bind(offset);

    #[derive(sqlx::FromRow)]
    struct BillingRow {
        id: Uuid,
        period_start: NaiveDate,
        period_end: NaiveDate,
        gross_fee_cents: i32,
        reversal_cents: i32,
        net_fee_cents: i32,
        status: String,
        paid_at: Option<chrono::DateTime<Utc>>,
        proof_object_key: Option<String>,
        notes: Option<String>,
        is_trial_waived: bool,
        simulated_fee_cents: i32,
        total_billed_orders: i64,
        total_billed_qty: i64,
        total_free_qty: i64,
    }

    let rows: Vec<BillingRow> = data_qb.build_query_as().fetch_all(pool.get_ref()).await?;
    let mut items = Vec::with_capacity(rows.len());

    for r in rows {
        let proof_url = match r.proof_object_key.as_deref() {
            Some(key) if !key.is_empty() => r2.presign_get(key).await.ok(),
            _ => None,
        };
        items.push(BillingSummaryDto {
            id: r.id,
            period_start: r.period_start.format("%Y-%m-%d").to_string(),
            period_end: r.period_end.format("%Y-%m-%d").to_string(),
            gross_fee_cents: r.gross_fee_cents,
            reversal_cents: r.reversal_cents,
            net_fee_cents: r.net_fee_cents,
            is_trial_waived: r.is_trial_waived,
            simulated_fee_cents: r.simulated_fee_cents,
            status: r.status,
            paid_at: r.paid_at.map(|d| d.timestamp_millis()),
            proof_url,
            notes: r.notes,
            total_billed_orders: r.total_billed_orders,
            total_billed_qty: r.total_billed_qty,
            total_free_qty: r.total_free_qty,
        });
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "items": items,
        "total": total,
        "page": page,
        "per_page": per_page,
    })))
}

#[get("/superadmin/billing/{id}")]
pub async fn get_billing_detail(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    path: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
    let billing_id = path.into_inner();

    #[derive(sqlx::FromRow)]
    struct DetailBillingRow {
        id: Uuid,
        period_start: NaiveDate,
        period_end: NaiveDate,
        gross_fee_cents: i32,
        reversal_cents: i32,
        net_fee_cents: i32,
        status: String,
        paid_at: Option<chrono::DateTime<Utc>>,
        proof_object_key: Option<String>,
        notes: Option<String>,
        is_trial_waived: bool,
        simulated_fee_cents: i32,
    }

    let b = sqlx::query_as::<_, DetailBillingRow>(
        "SELECT id, period_start, period_end, gross_fee_cents, reversal_cents, net_fee_cents,
                status::text AS status, paid_at, proof_object_key, notes, is_trial_waived, simulated_fee_cents
         FROM weekly_billings WHERE id = $1",
    )
    .bind(billing_id)
    .fetch_optional(pool.get_ref())
    .await?
    .ok_or_else(|| AppError::NotFound("Tagihan tidak ditemukan".into()))?;

    let proof_url = match b.proof_object_key.as_deref() {
        Some(key) if !key.is_empty() => r2.presign_get(key).await.ok(),
        _ => None,
    };

    type LineRow = (
        Uuid,
        String,
        String,
        i32,
        bool,
        i32,
        bool,
        i32,
        i32,
        chrono::DateTime<Utc>,
    );

    let line_rows = sqlx::query_as::<_, LineRow>(
        r#"
        SELECT bli.order_id, o.ref, o.customer_name, bli.total_qty, bli.is_free,
               bli.fee_cents, bli.is_reversed, bli.reversal_cents, bli.net_fee_cents,
               o.created_at
        FROM billing_line_items bli
        JOIN orders o ON o.id = bli.order_id
        WHERE bli.billing_id = $1
        ORDER BY o.created_at ASC
        "#,
    )
    .bind(billing_id)
    .fetch_all(pool.get_ref())
    .await?;

    let lines: Vec<serde_json::Value> = line_rows
        .into_iter()
        .map(|l| {
            serde_json::json!({
                "order_id": l.0,
                "ref": l.1,
                "customer_name": l.2,
                "total_qty": l.3,
                "is_free": l.4,
                "fee_cents": l.5,
                "is_reversed": l.6,
                "reversal_cents": l.7,
                "net_fee_cents": l.8,
                "created_at": l.9.timestamp_millis(),
            })
        })
        .collect();

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "billing": {
            "id": b.id,
            "period_start": b.period_start.format("%Y-%m-%d").to_string(),
            "period_end": b.period_end.format("%Y-%m-%d").to_string(),
            "gross_fee_cents": b.gross_fee_cents,
            "reversal_cents": b.reversal_cents,
            "net_fee_cents": b.net_fee_cents,
            "is_trial_waived": b.is_trial_waived,
            "simulated_fee_cents": b.simulated_fee_cents,
            "status": b.status,
            "paid_at": b.paid_at.map(|d| d.timestamp_millis()),
            "proof_url": proof_url,
            "notes": b.notes,
        },
        "lines": lines,
    })))
}

#[post("/superadmin/billing/{id}/proof/upload-url")]
pub async fn request_billing_proof_upload_url(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    path: web::Path<Uuid>,
    body: web::Json<UploadUrlReq>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
    let billing_id = path.into_inner();

    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM weekly_billings WHERE id = $1)")
            .bind(billing_id)
            .fetch_one(pool.get_ref())
            .await?;
    if !exists {
        return Err(AppError::NotFound("Tagihan tidak ditemukan".into()));
    }

    let presigned = r2
        .presign_put(
            UploadContext::BillingProof(billing_id),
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
pub struct MarkPaidReq {
    pub proof_object_key: Option<String>,
    pub notes: Option<String>,
}

#[patch("/superadmin/billing/{id}/mark-paid")]
pub async fn mark_billing_paid(
    user: AuthUser,
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    path: web::Path<Uuid>,
    body: web::Json<MarkPaidReq>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
    let billing_id = path.into_inner();

    if let Some(ref key) = body.proof_object_key {
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            let expected_prefix = format!("billing/{billing_id}/");
            if !r2.matches_prefix(trimmed, &expected_prefix) {
                return Err(AppError::BadRequest(
                    "object_key bukti billing tidak valid".into(),
                ));
            }
        }
    }

    let res = sqlx::query(
        r#"
        UPDATE weekly_billings
        SET status = 'paid',
            paid_at = NOW(),
            paid_by_user_id = $2,
            proof_object_key = COALESCE($3, proof_object_key),
            proof_expires_at = CASE WHEN $3 IS NOT NULL THEN NOW() + INTERVAL '365 days' ELSE proof_expires_at END,
            notes = COALESCE($4, notes)
        WHERE id = $1 AND status IN ('pending', 'overdue')
        "#,
    )
    .bind(billing_id)
    .bind(user.id)
    .bind(body.proof_object_key.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(body.notes.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .execute(pool.get_ref())
    .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::BadRequest(
            "Tagihan tidak ditemukan atau sudah lunas".into(),
        ));
    }

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "status": "paid",
    })))
}

#[post("/superadmin/billing/sync")]
pub async fn sync_weekly_billing(
    user: AuthUser,
    pool: web::Data<PgPool>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
    run_daily_billing_if_due(pool.get_ref()).await?;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[get("/superadmin/config")]
pub async fn get_platform_config(
    user: AuthUser,
    pool: web::Data<PgPool>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;

    let row = sqlx::query_as::<_, (Uuid, String, i32, bool, Option<String>)>(
        "SELECT id, billing_period, overdue_after_days, is_trial, terms_and_conditions_text
         FROM platform_config LIMIT 1",
    )
    .fetch_one(pool.get_ref())
    .await?;

    let suspend_policy = load_suspend_policy(pool.get_ref()).await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "id": row.0,
        "fee_per_qty_cents": FIXED_FEE_PER_QTY,
        "free_threshold_qty": FIXED_FREE_THRESHOLD_QTY,
        "billing_period": row.1,
        "overdue_after_days": row.2,
        "is_trial": row.3,
        "terms_and_conditions_text": row.4,
        "suspend_policy": suspend_policy,
    })))
}

#[derive(Deserialize)]
pub struct UpdatePlatformConfigReq {
    pub is_trial: Option<bool>,
    pub terms_and_conditions_text: Option<String>,
    pub proof_rejection_enabled: Option<bool>,
    pub proof_rejection_max_count: Option<i32>,
    pub proof_rejection_duration_days: Option<i32>,
    pub unpaid_cancel_enabled: Option<bool>,
    pub unpaid_cancel_max_per_day: Option<i32>,
    pub unpaid_cancel_duration_mode: Option<String>,
    pub unpaid_cancel_duration_days: Option<i32>,
}

#[patch("/superadmin/config")]
pub async fn update_platform_config(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<UpdatePlatformConfigReq>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;

    if let Some(v) = body.proof_rejection_max_count {
        if !(1..=20).contains(&v) {
            return Err(AppError::BadRequest(
                "Batas penolakan bukti bayar harus antara 1 sampai 20".into(),
            ));
        }
    }
    if let Some(v) = body.proof_rejection_duration_days {
        if !(1..=365).contains(&v) {
            return Err(AppError::BadRequest(
                "Durasi suspend penolakan bukti harus antara 1 sampai 365 hari".into(),
            ));
        }
    }
    if let Some(v) = body.unpaid_cancel_max_per_day {
        if !(1..=50).contains(&v) {
            return Err(AppError::BadRequest(
                "Batas batal sebelum bayar per hari harus antara 1 sampai 50".into(),
            ));
        }
    }
    if let Some(ref mode) = body.unpaid_cancel_duration_mode {
        if !matches!(mode.as_str(), "end_of_day" | "custom_days") {
            return Err(AppError::BadRequest(
                "unpaid_cancel_duration_mode harus end_of_day atau custom_days".into(),
            ));
        }
    }
    if let Some(v) = body.unpaid_cancel_duration_days {
        if !(1..=365).contains(&v) {
            return Err(AppError::BadRequest(
                "Durasi suspend batal sebelum bayar harus antara 1 sampai 365 hari".into(),
            ));
        }
    }

    let id: Uuid = sqlx::query_scalar("SELECT id FROM platform_config LIMIT 1")
        .fetch_one(pool.get_ref())
        .await?;

    sqlx::query(
        r#"
        UPDATE platform_config SET
            fee_per_qty_cents = $2,
            free_threshold_qty = $3,
            is_trial = COALESCE($4, is_trial),
            proof_rejection_enabled = COALESCE($5, proof_rejection_enabled),
            proof_rejection_max_count = COALESCE($6, proof_rejection_max_count),
            proof_rejection_duration_days = COALESCE($7, proof_rejection_duration_days),
            unpaid_cancel_enabled = COALESCE($8, unpaid_cancel_enabled),
            unpaid_cancel_max_per_day = COALESCE($9, unpaid_cancel_max_per_day),
            unpaid_cancel_duration_mode = COALESCE($10, unpaid_cancel_duration_mode),
            unpaid_cancel_duration_days = COALESCE($11, unpaid_cancel_duration_days)
        WHERE id = $1
        "#,
    )
    .bind(id)
    .bind(FIXED_FEE_PER_QTY)
    .bind(FIXED_FREE_THRESHOLD_QTY)
    .bind(body.is_trial)
    .bind(body.proof_rejection_enabled)
    .bind(body.proof_rejection_max_count)
    .bind(body.proof_rejection_duration_days)
    .bind(body.unpaid_cancel_enabled)
    .bind(body.unpaid_cancel_max_per_day)
    .bind(body.unpaid_cancel_duration_mode.as_deref())
    .bind(body.unpaid_cancel_duration_days)
    .execute(pool.get_ref())
    .await?;

    if let Some(ref tc) = body.terms_and_conditions_text {
        let trimmed = tc.trim();
        let next_tc: Option<&str> = if trimmed.is_empty() { None } else { Some(trimmed) };
        sqlx::query("UPDATE platform_config SET terms_and_conditions_text = $2 WHERE id = $1")
            .bind(id)
            .bind(next_tc)
            .execute(pool.get_ref())
            .await?;
    }

    hub.publish("store.config_updated", serde_json::json!({})).await;

    let suspend_policy: SuspendPolicyDto = load_suspend_policy(pool.get_ref()).await?;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "suspend_policy": suspend_policy,
    })))
}

#[get("/superadmin/suspends")]
pub async fn list_superadmin_suspends(
    req: HttpRequest,
    user: AuthUser,
    pool: web::Data<PgPool>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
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

#[derive(Deserialize)]
pub struct ManualSuspendReq {
    pub browser_id: Option<String>,
    pub days: i32,
    pub reason: Option<String>,
}

#[post("/superadmin/suspends/manual")]
pub async fn manual_suspend_superadmin(
    req: HttpRequest,
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<ManualSuspendReq>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
    let bid = body
        .browser_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| extract_browser_id(&req))
        .ok_or_else(|| AppError::BadRequest("browser_id tidak ditemukan".into()))?;

    let days = body.days.clamp(1, 3650);
    let reason = body
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Disuspend manual oleh pengelola.");

    let until = Utc::now() + Duration::days(days as i64);
    let mut tx = pool.begin().await?;
    apply_browser_suspend_tx(&mut tx, &bid, "manual", until, reason).await?;
    tx.commit().await?;

    let until_ms = until.timestamp_millis();
    hub.publish(
        "customer.suspended",
        serde_json::json!({
            "browser_id": &bid,
            "suspended_until": until_ms,
            "suspend_category": "manual",
            "suspend_reason": reason,
        }),
    )
    .await;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "ok": true,
        "browser_id": bid,
        "suspended_until": until_ms,
        "suspend_reason": reason,
    })))
}

#[derive(Deserialize, Default)]
pub struct SuperadminResetSuspendReq {
    pub browser_id: Option<String>,
    #[serde(default)]
    pub all: bool,
}

#[post("/superadmin/suspends/reset")]
pub async fn reset_superadmin_suspend(
    req: HttpRequest,
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: Option<web::Json<SuperadminResetSuspendReq>>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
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

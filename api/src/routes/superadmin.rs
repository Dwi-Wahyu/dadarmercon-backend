use crate::error::AppError;
use crate::routes::orders::UploadUrlReq;
use crate::services::auth::AuthUser;
use crate::services::cron::run_daily_billing_if_due;
use crate::services::r2::{R2Service, UploadContext};
use crate::services::redis_ws::RealtimeHub;
use actix_web::{get, patch, post, web, HttpResponse};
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

    let (fee_per_qty, free_threshold, is_trial): (i32, i32, bool) = sqlx::query_as(
        "SELECT fee_per_qty_cents, free_threshold_qty, is_trial FROM platform_config LIMIT 1",
    )
    .fetch_one(pool.get_ref())
    .await?;

    // Live calculation for today's unbilled done orders
    let today_orders = sqlx::query_as::<_, (Uuid, i64)>(
        r#"
        SELECT o.id, COALESCE(SUM(ol.qty), 0)::bigint AS total_qty
        FROM orders o
        JOIN order_lines ol ON ol.order_id = o.id
        WHERE o.status = 'done'
          AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date = $1
          AND o.billing_id IS NULL
        GROUP BY o.id
        "#,
    )
    .bind(today)
    .fetch_all(pool.get_ref())
    .await?;

    let mut today_simulated_fee: i64 = 0;
    for (_, qty64) in &today_orders {
        let qty = *qty64 as i32;
        if qty <= free_threshold {
            today_simulated_fee += (qty * fee_per_qty) as i64;
        }
    }
    let today_effective_fee: i64 = if is_trial { 0 } else { today_simulated_fee };

    // Refund reversals resolved today
    let today_reversal: i64 = if is_trial {
        0
    } else {
        sqlx::query_scalar(
            r#"
            SELECT COALESCE(SUM(bli.fee_cents), 0)::bigint
            FROM disputes d
            JOIN billing_line_items bli ON bli.order_id = d.order_id
            WHERE d.type = 'refund'
              AND d.status = 'resolved'
              AND (COALESCE(d.resolved_at, d.updated_at) AT TIME ZONE 'Asia/Jakarta')::date = $1
              AND bli.is_reversed = FALSE
            "#,
        )
        .bind(today)
        .fetch_one(pool.get_ref())
        .await?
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
    path: web::Path<Uuid>,
    body: web::Json<MarkPaidReq>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;
    let billing_id = path.into_inner();

    if let Some(ref key) = body.proof_object_key {
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            let expected_prefix = format!("billing/{billing_id}/");
            if !trimmed.starts_with(&expected_prefix) {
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

    let row = sqlx::query_as::<_, (Uuid, i32, i32, String, i32, bool)>(
        "SELECT id, fee_per_qty_cents, free_threshold_qty, billing_period, overdue_after_days, is_trial
         FROM platform_config LIMIT 1",
    )
    .fetch_one(pool.get_ref())
    .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "id": row.0,
        "fee_per_qty_cents": row.1,
        "free_threshold_qty": row.2,
        "billing_period": row.3,
        "overdue_after_days": row.4,
        "is_trial": row.5,
    })))
}

#[derive(Deserialize)]
pub struct UpdatePlatformConfigReq {
    pub fee_per_qty_cents: Option<i32>,
    pub free_threshold_qty: Option<i32>,
    pub overdue_after_days: Option<i32>,
    pub is_trial: Option<bool>,
}

#[patch("/superadmin/config")]
pub async fn update_platform_config(
    user: AuthUser,
    pool: web::Data<PgPool>,
    hub: web::Data<RealtimeHub>,
    body: web::Json<UpdatePlatformConfigReq>,
) -> Result<HttpResponse, AppError> {
    user.require_superadmin()?;

    if let Some(fee) = body.fee_per_qty_cents {
        if fee < 0 {
            return Err(AppError::BadRequest("fee_per_qty_cents tidak boleh negatif".into()));
        }
    }
    if let Some(th) = body.free_threshold_qty {
        if th < 1 {
            return Err(AppError::BadRequest("free_threshold_qty minimal 1".into()));
        }
    }
    if let Some(days) = body.overdue_after_days {
        if days < 1 {
            return Err(AppError::BadRequest("overdue_after_days minimal 1".into()));
        }
    }

    let id: Uuid = sqlx::query_scalar("SELECT id FROM platform_config LIMIT 1")
        .fetch_one(pool.get_ref())
        .await?;

    sqlx::query(
        r#"
        UPDATE platform_config SET
            fee_per_qty_cents = COALESCE($2, fee_per_qty_cents),
            free_threshold_qty = COALESCE($3, free_threshold_qty),
            overdue_after_days = COALESCE($4, overdue_after_days),
            is_trial = COALESCE($5, is_trial)
        WHERE id = $1
        "#,
    )
    .bind(id)
    .bind(body.fee_per_qty_cents)
    .bind(body.free_threshold_qty)
    .bind(body.overdue_after_days)
    .bind(body.is_trial)
    .execute(pool.get_ref())
    .await?;

    hub.publish("store.config_updated", serde_json::json!({})).await;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

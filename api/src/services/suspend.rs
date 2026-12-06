use crate::error::AppError;
use actix_web::HttpRequest;
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuspendPolicyDto {
    pub proof_rejection_enabled: bool,
    pub proof_rejection_max_count: i32,
    pub proof_rejection_duration_days: i32,
    pub unpaid_cancel_enabled: bool,
    pub unpaid_cancel_max_per_day: i32,
    pub unpaid_cancel_duration_mode: String,
    pub unpaid_cancel_duration_days: i32,
}

impl Default for SuspendPolicyDto {
    fn default() -> Self {
        Self {
            proof_rejection_enabled: true,
            proof_rejection_max_count: 3,
            proof_rejection_duration_days: 3,
            unpaid_cancel_enabled: true,
            unpaid_cancel_max_per_day: 3,
            unpaid_cancel_duration_mode: "end_of_day".to_string(),
            unpaid_cancel_duration_days: 1,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct BrowserSuspendDto {
    pub browser_id: String,
    pub fictitious_order_count: i32,
    pub unpaid_cancel_date: Option<String>,
    pub unpaid_cancel_count: i32,
    pub suspended_until: Option<i64>,
    pub suspend_category: Option<String>,
    pub suspend_reason: Option<String>,
    pub is_suspended: bool,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProofRejectionOutcome {
    pub enabled: bool,
    pub count: i32,
    pub max_count: i32,
    pub duration_days: i32,
    pub is_suspended: bool,
    pub suspended_until: Option<i64>,
    pub suspend_reason: Option<String>,
}

/// Extracts a sanitized guest browser identifier from `X-Browser-Id` header or `dm_browser_id` cookie.
pub fn extract_browser_id(req: &HttpRequest) -> Option<String> {
    let raw = req
        .headers()
        .get("x-browser-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            req.cookie("dm_browser_id")
                .map(|c| c.value().trim().to_string())
                .filter(|s| !s.is_empty())
        })?;

    if raw.len() > 128
        || !raw
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return None;
    }
    Some(raw)
}

#[derive(sqlx::FromRow)]
struct PolicyRow {
    proof_rejection_enabled: bool,
    proof_rejection_max_count: i32,
    proof_rejection_duration_days: i32,
    unpaid_cancel_enabled: bool,
    unpaid_cancel_max_per_day: i32,
    unpaid_cancel_duration_mode: String,
    unpaid_cancel_duration_days: i32,
}

impl From<PolicyRow> for SuspendPolicyDto {
    fn from(r: PolicyRow) -> Self {
        Self {
            proof_rejection_enabled: r.proof_rejection_enabled,
            proof_rejection_max_count: r.proof_rejection_max_count.clamp(1, 20),
            proof_rejection_duration_days: r.proof_rejection_duration_days.clamp(1, 365),
            unpaid_cancel_enabled: r.unpaid_cancel_enabled,
            unpaid_cancel_max_per_day: r.unpaid_cancel_max_per_day.clamp(1, 50),
            unpaid_cancel_duration_mode: if r.unpaid_cancel_duration_mode == "custom_days" {
                "custom_days".to_string()
            } else {
                "end_of_day".to_string()
            },
            unpaid_cancel_duration_days: r.unpaid_cancel_duration_days.clamp(1, 365),
        }
    }
}

pub async fn load_suspend_policy(pool: &PgPool) -> Result<SuspendPolicyDto, AppError> {
    let row = sqlx::query_as::<_, PolicyRow>(
        "SELECT proof_rejection_enabled, proof_rejection_max_count, proof_rejection_duration_days,
                unpaid_cancel_enabled, unpaid_cancel_max_per_day, unpaid_cancel_duration_mode, unpaid_cancel_duration_days
         FROM platform_config LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;

    Ok(row.map(Into::into).unwrap_or_default())
}

pub async fn load_suspend_policy_tx(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<SuspendPolicyDto, AppError> {
    let row = sqlx::query_as::<_, PolicyRow>(
        "SELECT proof_rejection_enabled, proof_rejection_max_count, proof_rejection_duration_days,
                unpaid_cancel_enabled, unpaid_cancel_max_per_day, unpaid_cancel_duration_mode, unpaid_cancel_duration_days
         FROM platform_config LIMIT 1",
    )
    .fetch_optional(&mut **tx)
    .await?;

    Ok(row.map(Into::into).unwrap_or_default())
}

#[derive(sqlx::FromRow)]
struct SuspendRow {
    browser_id: String,
    fictitious_order_count: i32,
    unpaid_cancel_date: Option<NaiveDate>,
    unpaid_cancel_count: i32,
    suspended_until: Option<DateTime<Utc>>,
    suspend_category: Option<String>,
    suspend_reason: Option<String>,
    updated_at: DateTime<Utc>,
}

fn row_to_dto(r: SuspendRow, now: DateTime<Utc>) -> BrowserSuspendDto {
    let is_suspended = r.suspended_until.is_some_and(|u| now < u);
    BrowserSuspendDto {
        browser_id: r.browser_id,
        fictitious_order_count: r.fictitious_order_count.max(0),
        unpaid_cancel_date: r
            .unpaid_cancel_date
            .map(|d| d.format("%Y-%m-%d").to_string()),
        unpaid_cancel_count: r.unpaid_cancel_count.max(0),
        suspended_until: r.suspended_until.map(|u| u.timestamp_millis()),
        suspend_category: r.suspend_category,
        suspend_reason: r.suspend_reason,
        is_suspended,
        updated_at: r.updated_at.timestamp_millis(),
    }
}

pub async fn get_browser_suspend(
    pool: &PgPool,
    browser_id: &str,
) -> Result<Option<BrowserSuspendDto>, AppError> {
    let row = sqlx::query_as::<_, SuspendRow>(
        "SELECT browser_id, fictitious_order_count, unpaid_cancel_date, unpaid_cancel_count,
                suspended_until, suspend_category, suspend_reason, updated_at
         FROM browser_suspends
         WHERE browser_id = $1",
    )
    .bind(browser_id)
    .fetch_optional(pool)
    .await?;

    let now = Utc::now();
    Ok(row.map(|r| row_to_dto(r, now)))
}

pub async fn apply_browser_suspend_tx(
    tx: &mut Transaction<'_, Postgres>,
    browser_id: &str,
    category: &str,
    until: DateTime<Utc>,
    reason: &str,
) -> Result<(), AppError> {
    sqlx::query(
        r#"
        INSERT INTO browser_suspends (
            browser_id, fictitious_order_count, unpaid_cancel_date, unpaid_cancel_count,
            suspended_until, suspend_category, suspend_reason, updated_at
        ) VALUES ($1, 0, NULL, 0, $2, $3, $4, NOW())
        ON CONFLICT (browser_id) DO UPDATE SET
            fictitious_order_count = 0,
            unpaid_cancel_date = NULL,
            unpaid_cancel_count = 0,
            suspended_until = EXCLUDED.suspended_until,
            suspend_category = EXCLUDED.suspend_category,
            suspend_reason = EXCLUDED.suspend_reason,
            updated_at = NOW()
        "#,
    )
    .bind(browser_id)
    .bind(until)
    .bind(category)
    .bind(reason)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Records an unpaid QR order timeout cancellation for `browser_id` and suspends if daily limit is reached.
pub async fn record_unpaid_cancel_tx(
    tx: &mut Transaction<'_, Postgres>,
    browser_id: &str,
) -> Result<Option<(DateTime<Utc>, String)>, AppError> {
    let policy = load_suspend_policy_tx(tx).await?;
    if !policy.unpaid_cancel_enabled {
        return Ok(None);
    }

    sqlx::query("INSERT INTO browser_suspends (browser_id) VALUES ($1) ON CONFLICT DO NOTHING")
        .bind(browser_id)
        .execute(&mut **tx)
        .await?;

    let (prev_date, prev_count): (Option<NaiveDate>, i32) = sqlx::query_as(
        "SELECT unpaid_cancel_date, unpaid_cancel_count FROM browser_suspends WHERE browser_id = $1 FOR UPDATE",
    )
    .bind(browser_id)
    .fetch_one(&mut **tx)
    .await?;

    let now_utc = Utc::now();
    let today_wib = (now_utc + Duration::hours(7)).date_naive();
    let count = if prev_date == Some(today_wib) {
        prev_count.max(0) + 1
    } else {
        1
    };

    if count < policy.unpaid_cancel_max_per_day {
        sqlx::query(
            "UPDATE browser_suspends SET unpaid_cancel_date = $2, unpaid_cancel_count = $3, updated_at = NOW() WHERE browser_id = $1",
        )
        .bind(browser_id)
        .bind(today_wib)
        .bind(count)
        .execute(&mut **tx)
        .await?;
        return Ok(None);
    }

    let until = if policy.unpaid_cancel_duration_mode == "end_of_day" {
        let next_day_wib = today_wib + Duration::days(1);
        let midnight_wib = next_day_wib.and_time(NaiveTime::MIN);
        let midnight_utc_naive = midnight_wib - Duration::hours(7);
        Utc.from_utc_datetime(&midnight_utc_naive)
    } else {
        now_utc + Duration::days(policy.unpaid_cancel_duration_days as i64)
    };

    let reason = format!(
        "Membatalkan pesanan sebelum membayar {}× dalam satu hari.",
        policy.unpaid_cancel_max_per_day
    );
    apply_browser_suspend_tx(tx, browser_id, "unpaid_cancel", until, &reason).await?;
    Ok(Some((until, reason)))
}

/// Evaluates payment proof rejection for `order_id` against Superadmin's suspend policy.
pub async fn record_proof_rejection_tx(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    browser_id: Option<&str>,
) -> Result<ProofRejectionOutcome, AppError> {
    let order_rejection_count: i32 = sqlx::query_scalar(
        "UPDATE orders SET proof_rejection_count = proof_rejection_count + 1 WHERE id = $1 RETURNING proof_rejection_count",
    )
    .bind(order_id)
    .fetch_one(&mut **tx)
    .await?;

    let policy = load_suspend_policy_tx(tx).await?;
    if !policy.proof_rejection_enabled {
        let current_count = if let Some(bid) = browser_id {
            sqlx::query_scalar::<_, i32>(
                "SELECT COALESCE((SELECT fictitious_order_count FROM browser_suspends WHERE browser_id = $1), 0)",
            )
            .bind(bid)
            .fetch_one(&mut **tx)
            .await?
        } else {
            0
        };
        return Ok(ProofRejectionOutcome {
            enabled: false,
            count: current_count.max(0),
            max_count: policy.proof_rejection_max_count,
            duration_days: policy.proof_rejection_duration_days,
            is_suspended: false,
            suspended_until: None,
            suspend_reason: None,
        });
    }

    let next_count = if let Some(bid) = browser_id {
        sqlx::query("INSERT INTO browser_suspends (browser_id) VALUES ($1) ON CONFLICT DO NOTHING")
            .bind(bid)
            .execute(&mut **tx)
            .await?;

        let current: i32 = sqlx::query_scalar(
            "SELECT fictitious_order_count FROM browser_suspends WHERE browser_id = $1 FOR UPDATE",
        )
        .bind(bid)
        .fetch_one(&mut **tx)
        .await?;
        current.max(0) + 1
    } else {
        order_rejection_count
    };

    if next_count < policy.proof_rejection_max_count {
        if let Some(bid) = browser_id {
            sqlx::query(
                "UPDATE browser_suspends SET fictitious_order_count = $2, updated_at = NOW() WHERE browser_id = $1",
            )
            .bind(bid)
            .bind(next_count)
            .execute(&mut **tx)
            .await?;
        }
        return Ok(ProofRejectionOutcome {
            enabled: true,
            count: next_count,
            max_count: policy.proof_rejection_max_count,
            duration_days: policy.proof_rejection_duration_days,
            is_suspended: false,
            suspended_until: None,
            suspend_reason: None,
        });
    }

    let days = policy.proof_rejection_duration_days;
    let until = Utc::now() + Duration::days(days as i64);
    let reason = format!(
        "Pesanan dibatalkan otomatis karena bukti pembayaran ditolak {}× (Browser disuspend {} hari).",
        policy.proof_rejection_max_count, days
    );

    if let Some(bid) = browser_id {
        apply_browser_suspend_tx(tx, bid, "proof_rejection", until, &reason).await?;
    }

    Ok(ProofRejectionOutcome {
        enabled: true,
        count: next_count,
        max_count: policy.proof_rejection_max_count,
        duration_days: days,
        is_suspended: true,
        suspended_until: Some(until.timestamp_millis()),
        suspend_reason: Some(reason),
    })
}

pub fn format_until_id(until: DateTime<Utc>) -> String {
    let wib = until + Duration::hours(7);
    wib.format("%d-%m-%Y %H:%M WIB").to_string()
}

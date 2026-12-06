use crate::routes::orders::{
    calculate_platform_fee_cents, restore_order_stock_tx, PLATFORM_FREE_THRESHOLD_QTY,
};
use crate::services::push::PushService;
use crate::services::r2::R2Service;
use crate::services::redis_ws::RealtimeHub;
use crate::services::suspend::record_unpaid_cancel_tx;
use chrono::{Duration as ChronoDuration, NaiveDate, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use std::time::Duration;
use uuid::Uuid;

pub fn spawn_background_jobs(pool: PgPool, r2: R2Service, hub: RealtimeHub, push: PushService) {
    // Fast 30s loop: expire unpaid QRIS orders, auto-refund overdue claimed orders, auto-confirm 15-min refund payouts
    let fast_pool = pool.clone();
    let fast_hub = hub.clone();
    let fast_push = push.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        loop {
            interval.tick().await;
            if let Err(e) = expire_unpaid_orders(&fast_pool, &fast_hub).await {
                tracing::error!("Expire unpaid orders job error: {e}");
            }
            if let Err(e) =
                auto_refund_expired_claimed_orders(&fast_pool, &fast_hub, &fast_push).await
            {
                tracing::error!("Auto-refund expired claimed orders job error: {e}");
            }
            if let Err(e) = auto_confirm_refunds(&fast_pool, &fast_hub).await {
                tracing::error!("Auto-confirm refunds job error: {e}");
            }
        }
    });

    // Hourly loop: proof cleanup, overdue billings, daily billing generation
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3600));
        loop {
            interval.tick().await;
            if let Err(e) = cleanup_expired_proofs(&pool, &r2).await {
                tracing::error!("Proof cleanup job error: {e}");
            }
            if let Err(e) = mark_overdue_billings(&pool).await {
                tracing::error!("Auto-overdue billing job error: {e}");
            }
            if let Err(e) = run_daily_billing_if_due(&pool).await {
                tracing::error!("Daily billing job error: {e}");
            }
        }
    });
}

async fn expire_unpaid_orders(pool: &PgPool, hub: &RealtimeHub) -> Result<(), sqlx::Error> {
    let due_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM orders
         WHERE source = 'qr'
           AND status = 'waiting'
           AND canceled = FALSE
           AND payment_status IN ('unpaid', 'rejected')
           AND pay_by <= NOW()",
    )
    .fetch_all(pool)
    .await?;

    if due_ids.is_empty() {
        return Ok(());
    }

    let mut any_stock_restored = false;
    for order_id in due_ids {
        let mut tx = pool.begin().await?;
        let expired_row: Option<(String, Option<String>)> = sqlx::query_as(
            "UPDATE orders
             SET status = 'cancelled',
                 canceled = TRUE,
                 cancel_reason = 'Melewati batas waktu pembayaran',
                 canceled_at = NOW()
             WHERE id = $1
               AND status = 'waiting'
               AND payment_status IN ('unpaid', 'rejected')
               AND pay_by <= NOW()
             RETURNING payment_status::text, browser_id",
        )
        .bind(order_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some((pay_st, browser_id)) = expired_row {
            if let Ok(restored) = restore_order_stock_tx(&mut tx, order_id).await {
                if restored {
                    any_stock_restored = true;
                }
            }
            let mut suspended_info: Option<(String, i64, String)> = None;
            if pay_st == "unpaid" {
                if let Some(ref bid) = browser_id {
                    if let Ok(Some((until, reason))) = record_unpaid_cancel_tx(&mut tx, bid).await {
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
        }
    }

    if any_stock_restored {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    Ok(())
}

async fn auto_refund_expired_claimed_orders(
    pool: &PgPool,
    hub: &RealtimeHub,
    push: &PushService,
) -> Result<(), sqlx::Error> {
    let confirm_window_minutes: i32 =
        sqlx::query_scalar("SELECT confirm_window_minutes FROM store_config LIMIT 1")
            .fetch_optional(pool)
            .await?
            .unwrap_or(10)
            .clamp(1, 60);

    let due_orders: Vec<(Uuid, i32, i32, String)> = sqlx::query_as(
        r#"
        SELECT id, total_cents, queue_number, customer_name
        FROM orders
        WHERE source = 'qr'
          AND status = 'waiting'
          AND canceled = FALSE
          AND payment_status = 'claimed'
          AND COALESCE(proof_at, created_at) <= NOW() - ($1 * INTERVAL '1 minute')
        "#,
    )
    .bind(confirm_window_minutes)
    .fetch_all(pool)
    .await?;

    if due_orders.is_empty() {
        return Ok(());
    }

    let cancel_reason = format!(
        "Melewati batas waktu konfirmasi pembayaran kasir ({confirm_window_minutes} menit) — otomatis masuk Refund"
    );
    let mut any_stock_restored = false;

    for (order_id, total_cents, queue_number, customer_name) in due_orders {
        let mut tx = pool.begin().await?;
        let res = sqlx::query(
            "UPDATE orders
             SET status = 'cancelled',
                 canceled = TRUE,
                 cancel_reason = $2,
                 canceled_at = NOW()
             WHERE id = $1
               AND status = 'waiting'
               AND canceled = FALSE
               AND payment_status = 'claimed'",
        )
        .bind(order_id)
        .bind(&cancel_reason)
        .execute(&mut *tx)
        .await?;

        if res.rows_affected() == 0 {
            tx.rollback().await?;
            continue;
        }

        if let Ok(restored) = restore_order_stock_tx(&mut tx, order_id).await {
            if restored {
                any_stock_restored = true;
            }
        }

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
                    $1, $2, 'refund', 'open', $3, 'confirm_timeout',
                    'Batas waktu konfirmasi pembayaran habis', $4, '[]'::jsonb
                )
                "#,
            )
            .bind(dispute_id)
            .bind(order_id)
            .bind(total_cents)
            .bind(format!(
                "Batas waktu konfirmasi bukti transfer QRIS ({confirm_window_minutes} menit) telah habis sebelum dikonfirmasi kasir. Pesanan dibatalkan otomatis dan masuk antrean refund."
            ))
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
                "cancel_reason": &cancel_reason,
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

        if let Some(dispute_id) = created_dispute_id {
            hub.publish(
                "dispute.updated",
                serde_json::json!({
                    "dispute_id": dispute_id,
                    "order_id": order_id,
                    "type": "refund",
                    "status": "open",
                    "queue_number": queue_number,
                    "customer_name": &customer_name,
                    "amount_cents": total_cents,
                }),
            )
            .await;

            push.notify_order(
                pool,
                order_id,
                "Pesanan Masuk Refund Otomatis",
                &format!(
                    "Antrean #{queue_number:02} melewati batas waktu konfirmasi ({confirm_window_minutes} menit) dan masuk antrean refund."
                ),
                &format!("/order/{order_id}"),
                &format!("auto-refund-{order_id}"),
            )
            .await;

            push.notify_staff(
                pool,
                "Refund Otomatis Baru",
                &format!(
                    "Antrean #{queue_number:02} ({customer_name}) melewati batas waktu konfirmasi dan masuk daftar Refund."
                ),
                "/owner/disputes",
                &format!("auto-refund-staff-{dispute_id}"),
            )
            .await;
        }
    }

    if any_stock_restored {
        hub.publish("stock.updated", serde_json::json!({})).await;
    }

    Ok(())
}

async fn auto_confirm_refunds(pool: &PgPool, hub: &RealtimeHub) -> Result<(), sqlx::Error> {
    let due: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT id, order_id FROM disputes
         WHERE type = 'refund'
           AND status = 'approved'
           AND sent_at IS NOT NULL
           AND sent_at <= NOW() - INTERVAL '15 minutes'",
    )
    .fetch_all(pool)
    .await?;

    for (dispute_id, order_id) in due {
        let mut tx = pool.begin().await?;
        let res = sqlx::query(
            "UPDATE disputes
             SET status = 'resolved',
                 received_at = NOW(),
                 resolved_at = NOW(),
                 received_auto = TRUE
             WHERE id = $1 AND status = 'approved' AND sent_at IS NOT NULL",
        )
        .bind(dispute_id)
        .execute(&mut *tx)
        .await?;

        if res.rows_affected() > 0 {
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
        }
    }

    Ok(())
}

/// Cancels/reverses platform commission for a refunded order once the refund is resolved.
/// - If the order's daily billing is still unpaid (`pending`/`overdue`), immediately reduces the billing.
/// - If the billing was already `paid`, leaves `is_reversed = FALSE` so the next daily billing applies the credit.
pub async fn reverse_order_commission_tx(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
) -> Result<(), sqlx::Error> {
    let bli = sqlx::query_as::<_, (Uuid, Uuid, i32, String, bool)>(
        r#"
        SELECT bli.id, bli.billing_id, bli.fee_cents, wb.status::text, wb.is_trial_waived
        FROM billing_line_items bli
        JOIN weekly_billings wb ON wb.id = bli.billing_id
        WHERE bli.order_id = $1 AND bli.is_reversed = FALSE
        "#,
    )
    .bind(order_id)
    .fetch_optional(&mut **tx)
    .await?;

    if let Some((bli_id, billing_id, fee_cents, billing_status, is_trial_waived)) = bli {
        if is_trial_waived {
            sqlx::query("UPDATE billing_line_items SET is_reversed = TRUE WHERE id = $1")
                .bind(bli_id)
                .execute(&mut **tx)
                .await?;
            return Ok(());
        }

        if billing_status != "paid" && fee_cents > 0 {
            sqlx::query(
                "UPDATE billing_line_items
                 SET is_reversed = TRUE, reversal_cents = $2, net_fee_cents = 0
                 WHERE id = $1",
            )
            .bind(bli_id)
            .bind(fee_cents)
            .execute(&mut **tx)
            .await?;

            sqlx::query(
                "UPDATE weekly_billings
                 SET reversal_cents = reversal_cents + $2,
                     net_fee_cents = gross_fee_cents - (reversal_cents + $2)
                 WHERE id = $1",
            )
            .bind(billing_id)
            .bind(fee_cents)
            .execute(&mut **tx)
            .await?;
        }
    }

    Ok(())
}

async fn cleanup_expired_proofs(pool: &PgPool, r2: &R2Service) -> Result<(), sqlx::Error> {
    let expired_orders = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT id, proof_object_key FROM orders
         WHERE proof_object_key IS NOT NULL AND proof_expires_at < NOW()",
    )
    .fetch_all(pool)
    .await?;

    for (order_id, key) in expired_orders {
        if let Err(e) = r2.delete_object(&key).await {
            tracing::warn!("Failed to delete expired order proof '{key}' from R2 (will retry): {e}");
            continue;
        }
        sqlx::query(
            "UPDATE orders SET proof_object_key = NULL, proof_expires_at = NULL WHERE id = $1",
        )
        .bind(order_id)
        .execute(pool)
        .await?;
    }

    let expired_disputes = sqlx::query_as::<_, (Uuid, Option<String>, serde_json::Value)>(
        "SELECT id, proof_object_key, photo_keys FROM disputes
         WHERE proof_expires_at IS NOT NULL AND proof_expires_at < NOW()
           AND (proof_object_key IS NOT NULL OR jsonb_array_length(photo_keys) > 0)",
    )
    .fetch_all(pool)
    .await?;

    for (dispute_id, single_key, photo_keys) in expired_disputes {
        let mut all_deleted = true;
        if let Some(key) = single_key {
            if let Err(e) = r2.delete_object(&key).await {
                tracing::warn!("Failed to delete expired dispute proof '{key}' from R2: {e}");
                all_deleted = false;
            }
        }
        if let Some(arr) = photo_keys.as_array() {
            for val in arr {
                if let Some(key) = val.as_str() {
                    if let Err(e) = r2.delete_object(key).await {
                        tracing::warn!("Failed to delete expired dispute photo '{key}' from R2: {e}");
                        all_deleted = false;
                    }
                }
            }
        }
        if !all_deleted {
            continue;
        }
        sqlx::query(
            "UPDATE disputes SET proof_object_key = NULL, photo_keys = '[]'::jsonb, proof_expires_at = NULL WHERE id = $1",
        )
        .bind(dispute_id)
        .execute(pool)
        .await?;
    }

    Ok(())
}

async fn mark_overdue_billings(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE weekly_billings
         SET status = 'overdue'
         WHERE status = 'pending'
           AND is_trial_waived = FALSE
           AND (NOW() - created_at) > (
             SELECT INTERVAL '1 day' * overdue_after_days FROM platform_config LIMIT 1
           )",
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// Runs daily billing for completed past days (up to 7 days back) if not yet generated.
pub async fn run_daily_billing_if_due(pool: &PgPool) -> Result<(), sqlx::Error> {
    let today_wib = (Utc::now() + ChronoDuration::hours(7)).date_naive();

    for days_ago in (1..=7).rev() {
        let target_day = today_wib - ChronoDuration::days(days_ago);
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM weekly_billings WHERE period_start = $1 AND period_end = $1)",
        )
        .bind(target_day)
        .fetch_one(pool)
        .await?;

        if !exists {
            generate_billing_for_period(pool, target_day, target_day).await?;
        }
    }
    Ok(())
}

pub async fn generate_billing_for_period(
    pool: &PgPool,
    period_start: NaiveDate,
    period_end: NaiveDate,
) -> Result<Option<Uuid>, sqlx::Error> {
    let mut tx = pool.begin().await?;

    let is_trial: bool = sqlx::query_scalar("SELECT is_trial FROM platform_config LIMIT 1")
        .fetch_one(&mut *tx)
        .await?;

    let orders = sqlx::query_as::<_, (Uuid, i64)>(
        r#"
        SELECT o.id, COALESCE(SUM(ol.qty), 0)::bigint AS total_qty
        FROM orders o
        JOIN order_lines ol ON ol.order_id = o.id
        WHERE o.status = 'done'
          AND o.source = 'qr'
          AND (o.created_at AT TIME ZONE 'Asia/Jakarta')::date BETWEEN $1 AND $2
          AND o.billing_id IS NULL
        GROUP BY o.id
        "#,
    )
    .bind(period_start)
    .bind(period_end)
    .fetch_all(&mut *tx)
    .await?;

    // Check refund reversals resolved in this period (for already-billed paid orders)
    let reversals = sqlx::query_as::<_, (Uuid, i32)>(
        r#"
        SELECT bli.id, bli.fee_cents
        FROM disputes d
        JOIN billing_line_items bli ON bli.order_id = d.order_id
        WHERE d.type = 'refund'
          AND d.status = 'resolved'
          AND (COALESCE(d.resolved_at, d.updated_at) AT TIME ZONE 'Asia/Jakarta')::date BETWEEN $1 AND $2
          AND bli.is_reversed = FALSE
        "#,
    )
    .bind(period_start)
    .bind(period_end)
    .fetch_all(&mut *tx)
    .await?;

    if orders.is_empty() && reversals.is_empty() {
        tx.rollback().await?;
        return Ok(None);
    }

    let resolved_refund_order_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT DISTINCT order_id FROM disputes WHERE type = 'refund' AND status = 'resolved'",
    )
    .fetch_all(&mut *tx)
    .await?;

    let mut gross_fee: i32 = 0;
    let mut same_period_reversal: i32 = 0;
    let mut items_to_insert: Vec<(Uuid, i32, bool, i32, bool)> = Vec::with_capacity(orders.len());
    for (order_id, qty64) in &orders {
        let qty = *qty64 as i32;
        let is_free = qty > PLATFORM_FREE_THRESHOLD_QTY;
        let fee = calculate_platform_fee_cents("qr", qty, false);
        let is_reversed = !is_free && resolved_refund_order_ids.contains(order_id);
        gross_fee += fee;
        if is_reversed {
            same_period_reversal += fee;
        }
        items_to_insert.push((*order_id, qty, is_free, fee, is_reversed));
    }

    let mut total_reversal: i32 = same_period_reversal;
    if !is_trial {
        for (bli_id, orig_fee) in &reversals {
            total_reversal += *orig_fee;
            sqlx::query(
                "UPDATE billing_line_items
                 SET is_reversed = TRUE, reversal_cents = $1, net_fee_cents = fee_cents - $1
                 WHERE id = $2",
            )
            .bind(*orig_fee)
            .bind(*bli_id)
            .execute(&mut *tx)
            .await?;
        }
    }

    let billing_id = Uuid::new_v4();

    if is_trial {
        // Trial mode active: record simulated fee for transparency, waive actual charge (Rp 0)
        sqlx::query(
            r#"
            INSERT INTO weekly_billings (
              id, period_start, period_end, gross_fee_cents, reversal_cents, net_fee_cents,
              status, paid_at, is_trial_waived, simulated_fee_cents, notes
            ) VALUES ($1, $2, $3, 0, 0, 0, 'paid', NOW(), TRUE, $4, 'Gratis Masa Uji Coba')
            "#,
        )
        .bind(billing_id)
        .bind(period_start)
        .bind(period_end)
        .bind(gross_fee - same_period_reversal)
        .execute(&mut *tx)
        .await?;
    } else {
        let net_fee = gross_fee - total_reversal;
        sqlx::query(
            r#"
            INSERT INTO weekly_billings (
              id, period_start, period_end, gross_fee_cents, reversal_cents, net_fee_cents,
              status, is_trial_waived, simulated_fee_cents
            ) VALUES ($1, $2, $3, $4, $5, $6, 'pending', FALSE, $4)
            "#,
        )
        .bind(billing_id)
        .bind(period_start)
        .bind(period_end)
        .bind(gross_fee)
        .bind(total_reversal)
        .bind(net_fee)
        .execute(&mut *tx)
        .await?;
    }

    for (order_id, qty, is_free, fee, is_reversed) in items_to_insert {
        let effective_fee = if is_trial { 0 } else { fee };
        let rev = if is_trial {
            0
        } else if is_reversed {
            effective_fee
        } else {
            0
        };
        let item_net = effective_fee - rev;
        sqlx::query(
            r#"
            INSERT INTO billing_line_items (
              billing_id, order_id, total_qty, is_free, fee_cents, is_reversed, reversal_cents, net_fee_cents
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(billing_id)
        .bind(order_id)
        .bind(qty)
        .bind(is_free)
        .bind(effective_fee)
        .bind(is_reversed)
        .bind(rev)
        .bind(item_net)
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE orders SET billing_id = $1 WHERE id = $2")
            .bind(billing_id)
            .bind(order_id)
            .execute(&mut *tx)
            .await?;
    }

    tx.commit().await?;
    Ok(Some(billing_id))
}

use crate::config::AppConfig;
use crate::error::AppError;
use crate::services::auth::try_extract_auth;
use crate::services::push::PushService;
use actix_web::{delete, get, post, web, HttpRequest, HttpResponse};
use serde::Deserialize;
use sqlx::PgPool;
use uuid::Uuid;

#[get("/push/vapid-public-key")]
pub async fn get_vapid_key(push: web::Data<PushService>) -> HttpResponse {
    HttpResponse::Ok().json(serde_json::json!({
        "public_key": push.public_key,
        "enabled": push.is_enabled(),
    }))
}

#[derive(Deserialize)]
pub struct PushKeys {
    pub p256dh: String,
    pub auth: String,
}

#[derive(Deserialize)]
pub struct SubscriptionInput {
    pub endpoint: String,
    pub keys: PushKeys,
}

#[derive(Deserialize)]
pub struct SubscribeReq {
    pub order_id: Option<Uuid>,
    pub subscription: SubscriptionInput,
}

#[post("/push/subscribe")]
pub async fn subscribe_push(
    req: HttpRequest,
    pool: web::Data<PgPool>,
    cfg: web::Data<AppConfig>,
    body: web::Json<SubscribeReq>,
) -> Result<HttpResponse, AppError> {
    let auth_user = try_extract_auth(&req, &cfg);
    let user_id = auth_user.map(|u| u.id);

    if user_id.is_none() && body.order_id.is_none() {
        return Err(AppError::BadRequest(
            "order_id atau sesi login diperlukan untuk subscribe push".into(),
        ));
    }

    sqlx::query(
        r#"
        INSERT INTO push_subscriptions (user_id, order_id, endpoint, p256dh, auth, updated_at)
        VALUES ($1, $2, $3, $4, $5, NOW())
        ON CONFLICT (endpoint) DO UPDATE SET
          user_id = COALESCE(EXCLUDED.user_id, push_subscriptions.user_id),
          order_id = COALESCE(EXCLUDED.order_id, push_subscriptions.order_id),
          p256dh = EXCLUDED.p256dh,
          auth = EXCLUDED.auth,
          updated_at = NOW()
        "#,
    )
    .bind(user_id)
    .bind(body.order_id)
    .bind(&body.subscription.endpoint)
    .bind(&body.subscription.keys.p256dh)
    .bind(&body.subscription.keys.auth)
    .execute(pool.get_ref())
    .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize)]
pub struct UnsubscribeReq {
    pub endpoint: String,
}

#[delete("/push/unsubscribe")]
pub async fn unsubscribe_push(
    pool: web::Data<PgPool>,
    body: web::Json<UnsubscribeReq>,
) -> Result<HttpResponse, AppError> {
    sqlx::query("DELETE FROM push_subscriptions WHERE endpoint = $1")
        .bind(&body.endpoint)
        .execute(pool.get_ref())
        .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "ok": true })))
}

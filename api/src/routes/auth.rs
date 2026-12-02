use crate::config::AppConfig;
use crate::error::AppError;
use crate::services::auth::{sign_jwt, verify_jwt, AuthUser, UserRole};
use actix_web::{
    cookie::{Cookie, SameSite},
    post, web, HttpRequest, HttpResponse,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Deserialize)]
pub struct LoginReq {
    pub username: String,
    pub password: String,
}

#[derive(Serialize)]
pub struct LoginRes {
    pub access_token: String,
    pub role: String,
    pub username: String,
    pub expires_in: i64,
}

#[post("/auth/login")]
pub async fn login(
    pool: web::Data<PgPool>,
    cfg: web::Data<AppConfig>,
    body: web::Json<LoginReq>,
) -> Result<HttpResponse, AppError> {
    let row = sqlx::query_as::<_, (Uuid, String, String, String)>(
        "SELECT id, username, password_hash, role::text FROM users WHERE username = $1",
    )
    .bind(body.username.trim())
    .fetch_optional(pool.get_ref())
    .await?
    .ok_or_else(|| AppError::Unauthorized("Username atau password salah".into()))?;

    let (id, username, hash, role_str) = row;
    let valid = bcrypt::verify(&body.password, &hash).unwrap_or(false);
    if !valid {
        return Err(AppError::Unauthorized("Username atau password salah".into()));
    }

    let role = UserRole::from_str(&role_str)
        .ok_or_else(|| AppError::Internal("Role tidak valid di DB".into()))?;

    let token = sign_jwt(id, &username, role.clone(), &cfg)?;

    let cookie = Cookie::build("dm_refresh", token.clone())
        .path("/api/auth")
        .http_only(true)
        .same_site(SameSite::Lax)
        .finish();

    Ok(HttpResponse::Ok().cookie(cookie).json(LoginRes {
        access_token: token,
        role: role.as_str().to_string(),
        username,
        expires_in: cfg.jwt_expires_secs,
    }))
}

#[post("/auth/refresh")]
pub async fn refresh(req: HttpRequest, cfg: web::Data<AppConfig>) -> Result<HttpResponse, AppError> {
    let bearer = req
        .headers()
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let cookie_token = req.cookie("dm_refresh").map(|c| c.value().to_string());
    let raw_token = bearer
        .or(cookie_token)
        .ok_or_else(|| AppError::Unauthorized("Refresh token tidak ditemukan".into()))?;

    let claims = verify_jwt(&raw_token, &cfg)?;
    let user = AuthUser {
        id: claims.sub,
        username: claims.username,
        role: claims.role,
    };

    let token = sign_jwt(user.id, &user.username, user.role.clone(), &cfg)?;
    let cookie = Cookie::build("dm_refresh", token.clone())
        .path("/api/auth")
        .http_only(true)
        .same_site(SameSite::Lax)
        .finish();

    Ok(HttpResponse::Ok().cookie(cookie).json(LoginRes {
        access_token: token,
        role: user.role.as_str().to_string(),
        username: user.username,
        expires_in: cfg.jwt_expires_secs,
    }))
}

#[post("/auth/logout")]
pub async fn logout() -> HttpResponse {
    let cookie = Cookie::build("dm_refresh", "")
        .path("/api/auth")
        .http_only(true)
        .max_age(actix_web::cookie::time::Duration::ZERO)
        .finish();
    HttpResponse::Ok()
        .cookie(cookie)
        .json(serde_json::json!({ "ok": true }))
}

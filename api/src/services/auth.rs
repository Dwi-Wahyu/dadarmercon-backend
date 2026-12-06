use crate::config::AppConfig;
use crate::error::AppError;
use actix_web::{dev::Payload, web, FromRequest, HttpRequest};
use chrono::Utc;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use std::future::{ready, Ready};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum UserRole {
    Owner,
    Kasir,
    Superadmin,
}

impl UserRole {
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "owner" => Some(Self::Owner),
            "kasir" => Some(Self::Kasir),
            "superadmin" => Some(Self::Superadmin),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Kasir => "kasir",
            Self::Superadmin => "superadmin",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claims {
    pub sub: Uuid,
    pub username: String,
    pub role: UserRole,
    pub exp: usize,
}

pub fn sign_jwt(
    user_id: Uuid,
    username: &str,
    role: UserRole,
    cfg: &AppConfig,
) -> Result<String, AppError> {
    let exp = (Utc::now().timestamp() + cfg.jwt_expires_secs) as usize;
    let claims = Claims {
        sub: user_id,
        username: username.to_string(),
        role,
        exp,
    };
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(cfg.jwt_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(format!("JWT encode failed: {e}")))
}

pub fn verify_jwt(token: &str, cfg: &AppConfig) -> Result<Claims, AppError> {
    decode::<Claims>(
        token,
        &DecodingKey::from_secret(cfg.jwt_secret.as_bytes()),
        &Validation::default(),
    )
    .map(|data| data.claims)
    .map_err(|_| AppError::Unauthorized("Token tidak valid atau sudah kedaluwarsa".into()))
}

#[derive(Debug, Clone)]
pub struct AuthUser {
    pub id: Uuid,
    pub username: String,
    pub role: UserRole,
}

impl AuthUser {
    pub fn require_staff(&self) -> Result<(), AppError> {
        match self.role {
            UserRole::Owner | UserRole::Kasir => Ok(()),
            UserRole::Superadmin => Err(AppError::Forbidden("Akses ditolak untuk role ini".into())),
        }
    }

    pub fn require_owner(&self) -> Result<(), AppError> {
        if self.role == UserRole::Owner {
            Ok(())
        } else {
            Err(AppError::Forbidden("Hanya owner yang dapat mengakses".into()))
        }
    }

    pub fn require_superadmin(&self) -> Result<(), AppError> {
        if self.role == UserRole::Superadmin {
            Ok(())
        } else {
            Err(AppError::Forbidden("Hanya superadmin yang dapat mengakses".into()))
        }
    }
}

impl FromRequest for AuthUser {
    type Error = AppError;
    type Future = Ready<Result<Self, Self::Error>>;

    fn from_request(req: &HttpRequest, _payload: &mut Payload) -> Self::Future {
        let cfg = match req.app_data::<web::Data<AppConfig>>() {
            Some(c) => c,
            None => return ready(Err(AppError::Internal("Missing AppConfig".into()))),
        };

        let auth_header = req
            .headers()
            .get("Authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");

        let token = match auth_header.strip_prefix("Bearer ") {
            Some(t) => t.trim(),
            None => return ready(Err(AppError::Unauthorized("Authorization header tidak ditemukan".into()))),
        };

        match verify_jwt(token, cfg) {
            Ok(claims) => ready(Ok(AuthUser {
                id: claims.sub,
                username: claims.username,
                role: claims.role,
            })),
            Err(e) => ready(Err(e)),
        }
    }
}

pub fn try_extract_auth(req: &HttpRequest, cfg: &AppConfig) -> Option<AuthUser> {
    let token = req
        .headers()
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)?;
    verify_jwt(token, cfg).ok().map(|c| AuthUser {
        id: c.sub,
        username: c.username,
        role: c.role,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg() -> AppConfig {
        AppConfig {
            bind_addr: "127.0.0.1:8080".into(),
            database_url: "postgres://localhost/test".into(),
            db_max_connections: 16,
            redis_url: "redis://127.0.0.1:6379".into(),
            redis_channel: "dadarmercon:events".into(),
            jwt_secret: "test-secret-key-at-least-32-chars-long".into(),
            jwt_expires_secs: 3600,
            r2_endpoint: String::new(),
            r2_access_key_id: String::new(),
            r2_secret_access_key: String::new(),
            r2_bucket_name: "test".into(),
            r2_public_url: String::new(),
            r2_key_prefix: String::new(),
            vapid_public_key: String::new(),
            vapid_private_key: String::new(),
            vapid_subject: "mailto:test@example.com".into(),
            cors_origin: "http://localhost:3000".into(),
        }
    }

    #[test]
    fn jwt_roundtrip_and_roles() {
        let cfg = test_cfg();
        let uid = Uuid::new_v4();
        let token = sign_jwt(uid, "owner", UserRole::Owner, &cfg).unwrap();
        let claims = verify_jwt(&token, &cfg).unwrap();
        assert_eq!(claims.sub, uid);
        assert_eq!(claims.username, "owner");
        assert_eq!(claims.role, UserRole::Owner);

        let staff = AuthUser {
            id: uid,
            username: "kasir".into(),
            role: UserRole::Kasir,
        };
        assert!(staff.require_staff().is_ok());
        assert!(staff.require_owner().is_err());
        assert!(staff.require_superadmin().is_err());
    }
}

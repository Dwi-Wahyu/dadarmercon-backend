use std::env;

#[derive(Clone, Debug)]
pub struct AppConfig {
    pub bind_addr: String,
    pub database_url: String,
    pub db_max_connections: u32,
    pub redis_url: String,
    pub redis_channel: String,
    pub jwt_secret: String,
    pub jwt_expires_secs: i64,
    pub r2_endpoint: String,
    pub r2_access_key_id: String,
    pub r2_secret_access_key: String,
    pub r2_bucket_name: String,
    pub r2_public_url: String,
    pub r2_key_prefix: String,
    pub vapid_public_key: String,
    pub vapid_private_key: String,
    pub vapid_subject: String,
    pub cors_origin: String,
}

impl AppConfig {
    pub fn from_env() -> Result<Self, String> {
        let get = |k: &str| env::var(k).map_err(|_| format!("Missing env var: {k}"));
        let get_or = |k: &str, default: &str| env::var(k).unwrap_or_else(|_| default.to_string());

        Ok(Self {
            bind_addr: get_or("BIND_ADDR", "127.0.0.1:8080"),
            database_url: get("DATABASE_URL")?,
            db_max_connections: get_or("DB_MAX_CONNECTIONS", "16")
                .parse::<u32>()
                .unwrap_or(16)
                .max(1),
            redis_url: get_or("REDIS_URL", "redis://127.0.0.1:6379"),
            redis_channel: {
                let ch = get_or("REDIS_CHANNEL", "dadarmercon:events");
                let trimmed = ch.trim();
                if trimmed.is_empty() {
                    "dadarmercon:events".to_string()
                } else {
                    trimmed.to_string()
                }
            },
            jwt_secret: get("JWT_SECRET")?,
            jwt_expires_secs: get_or("JWT_EXPIRES_SECS", "28800")
                .parse()
                .unwrap_or(28800),
            r2_endpoint: get_or("R2_ENDPOINT", ""),
            r2_access_key_id: get_or("R2_ACCESS_KEY_ID", ""),
            r2_secret_access_key: get_or("R2_SECRET_ACCESS_KEY", ""),
            r2_bucket_name: get_or("R2_BUCKET_NAME", "dadarmercon"),
            r2_public_url: get_or("R2_PUBLIC_URL", ""),
            r2_key_prefix: get_or("R2_KEY_PREFIX", "")
                .trim()
                .trim_matches('/')
                .to_string(),
            vapid_public_key: get_or("VAPID_PUBLIC_KEY", ""),
            vapid_private_key: get_or("VAPID_PRIVATE_KEY", ""),
            vapid_subject: get_or("VAPID_SUBJECT", "mailto:admin@dadar-mercon-kudapan.my.id"),
            cors_origin: get_or("CORS_ORIGIN", "https://dadar-mercon-kudapan.my.id"),
        })
    }
}

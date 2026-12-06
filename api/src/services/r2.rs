use crate::config::AppConfig;
use crate::error::AppError;
use aws_credential_types::Credentials;
use aws_sdk_s3::config::{BehaviorVersion, Region};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::Client;
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone)]
pub struct R2Service {
    client: Option<Client>,
    bucket: String,
    public_url: String,
    key_prefix: String,
}

#[derive(Debug, Clone, Copy)]
pub enum UploadContext {
    MenuProduct(Uuid),
    StoreQris(Uuid),
    OrderProof(Uuid),
    DisputeProof(Uuid),
    BillingProof(Uuid),
}

impl UploadContext {
    pub fn allowed_mimes(&self) -> &'static [&'static str] {
        match self {
            Self::MenuProduct(_) => &["image/jpeg", "image/png", "image/webp"],
            Self::StoreQris(_) | Self::OrderProof(_) | Self::DisputeProof(_) => {
                &["image/jpeg", "image/png"]
            }
            Self::BillingProof(_) => &["image/jpeg", "image/png", "application/pdf"],
        }
    }

    pub fn max_bytes(&self) -> u64 {
        match self {
            Self::MenuProduct(_)
            | Self::StoreQris(_)
            | Self::OrderProof(_)
            | Self::DisputeProof(_) => 5 * 1024 * 1024,
            Self::BillingProof(_) => 3 * 1024 * 1024,
        }
    }

    pub fn prefix(&self) -> String {
        match self {
            Self::MenuProduct(id) => format!("menu/{id}/"),
            Self::StoreQris(id) => format!("qris/{id}/"),
            Self::OrderProof(id) => format!("proofs/orders/{id}/"),
            Self::DisputeProof(id) => format!("proofs/disputes/{id}/"),
            Self::BillingProof(id) => format!("billing/{id}/"),
        }
    }

    pub fn build_object_key(&self, content_type: &str) -> String {
        let ext = match content_type {
            "image/png" => "png",
            "image/webp" => "webp",
            "application/pdf" => "pdf",
            _ => "jpg",
        };
        format!("{}{}.{ext}", self.prefix(), Uuid::new_v4())
    }
}

pub struct PresignedUpload {
    pub upload_url: String,
    pub object_key: String,
    pub expires_at_ms: i64,
}

fn is_placeholder(val: &str) -> bool {
    let v = val.trim();
    v.is_empty()
        || v.contains('<')
        || v.contains('>')
        || matches!(
            v,
            "your-access-key" | "your-secret-key" | "changeme" | "https://pub-xxx.r2.dev"
        )
}

fn normalize_endpoint(raw: &str, bucket: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if is_placeholder(trimmed) {
        return None;
    }
    if !(trimmed.starts_with("https://") || trimmed.starts_with("http://")) {
        return None;
    }
    let suffix = format!("/{bucket}");
    let cleaned = if !bucket.is_empty() && trimmed.ends_with(&suffix) {
        trimmed.strip_suffix(&suffix).unwrap_or(trimmed)
    } else {
        trimmed
    };
    Some(cleaned.to_string())
}

impl R2Service {
    pub fn new(cfg: &AppConfig) -> Self {
        let public_url = if is_placeholder(&cfg.r2_public_url) {
            String::new()
        } else {
            cfg.r2_public_url.trim().trim_end_matches('/').to_string()
        };
        let key_prefix = cfg.r2_key_prefix.trim().trim_matches('/').to_string();

        let Some(endpoint) = normalize_endpoint(&cfg.r2_endpoint, &cfg.r2_bucket_name) else {
            tracing::warn!("R2 endpoint not configured or still placeholder — uploads disabled");
            return Self {
                client: None,
                bucket: cfg.r2_bucket_name.clone(),
                public_url,
                key_prefix,
            };
        };

        if is_placeholder(&cfg.r2_access_key_id) || is_placeholder(&cfg.r2_secret_access_key) {
            tracing::warn!("R2 credentials not configured or still placeholder — uploads disabled");
            return Self {
                client: None,
                bucket: cfg.r2_bucket_name.clone(),
                public_url,
                key_prefix,
            };
        }

        let creds = Credentials::new(
            cfg.r2_access_key_id.trim(),
            cfg.r2_secret_access_key.trim(),
            None,
            None,
            "r2-env",
        );

        let s3_conf = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("auto"))
            .endpoint_url(&endpoint)
            .credentials_provider(creds)
            .force_path_style(true)
            .build();

        Self {
            client: Some(Client::from_conf(s3_conf)),
            bucket: cfg.r2_bucket_name.clone(),
            public_url,
            key_prefix,
        }
    }

    pub fn prefixed_key(&self, raw_key: &str) -> String {
        let trimmed = raw_key.trim_start_matches('/');
        if self.key_prefix.is_empty() {
            trimmed.to_string()
        } else {
            format!("{}/{}", self.key_prefix, trimmed)
        }
    }

    pub fn matches_prefix(&self, object_key: &str, raw_prefix: &str) -> bool {
        let expected = self.prefixed_key(raw_prefix);
        object_key.starts_with(&expected)
    }

    pub fn is_configured(&self) -> bool {
        self.client.is_some()
    }

    pub fn validate_upload(
        ctx: UploadContext,
        content_type: &str,
        file_size_bytes: u64,
    ) -> Result<String, AppError> {
        let mime = content_type.trim().to_ascii_lowercase();
        if !ctx.allowed_mimes().contains(&mime.as_str()) {
            return Err(AppError::UnsupportedMediaType(format!(
                "Tipe file '{mime}' tidak diizinkan. Diizinkan: {}",
                ctx.allowed_mimes().join(", ")
            )));
        }
        if file_size_bytes == 0 {
            return Err(AppError::BadRequest("Ukuran file tidak boleh 0 byte".into()));
        }
        if file_size_bytes > ctx.max_bytes() {
            return Err(AppError::PayloadTooLarge(format!(
                "Ukuran file melebihi batas maksimal {} KB",
                ctx.max_bytes() / 1024
            )));
        }
        Ok(mime)
    }

    pub async fn presign_put(
        &self,
        ctx: UploadContext,
        content_type: &str,
        file_size_bytes: u64,
    ) -> Result<PresignedUpload, AppError> {
        let mime = Self::validate_upload(ctx, content_type, file_size_bytes)?;

        let client = self.client.as_ref().ok_or_else(|| {
            AppError::ServiceUnavailable(
                "Penyimpanan R2 belum dikonfigurasi. Lengkapi R2_ENDPOINT, R2_ACCESS_KEY_ID, dan R2_SECRET_ACCESS_KEY di backend/.env."
                    .into(),
            )
        })?;

        let object_key = self.prefixed_key(&ctx.build_object_key(&mime));
        let ttl = Duration::from_secs(15 * 60);
        let presign_cfg = PresigningConfig::expires_in(ttl)
            .map_err(|e| AppError::Internal(format!("Presign config error: {e}")))?;

        let req = client
            .put_object()
            .bucket(&self.bucket)
            .key(&object_key)
            .content_type(&mime)
            .presigned(presign_cfg)
            .await
            .map_err(|e| AppError::Internal(format!("R2 presign put failed: {e}")))?;

        let expires_at_ms = chrono::Utc::now().timestamp_millis() + (15 * 60 * 1000);

        Ok(PresignedUpload {
            upload_url: req.uri().to_string(),
            object_key,
            expires_at_ms,
        })
    }

    pub async fn presign_get(&self, object_key: &str) -> Result<String, AppError> {
        let client = self.client.as_ref().ok_or_else(|| {
            AppError::ServiceUnavailable("Penyimpanan R2 belum dikonfigurasi.".into())
        })?;

        let presign_cfg = PresigningConfig::expires_in(Duration::from_secs(3600))
            .map_err(|e| AppError::Internal(format!("Presign config error: {e}")))?;

        let req = client
            .get_object()
            .bucket(&self.bucket)
            .key(object_key)
            .presigned(presign_cfg)
            .await
            .map_err(|e| AppError::Internal(format!("R2 presign get failed: {e}")))?;

        Ok(req.uri().to_string())
    }

    pub fn public_menu_url(&self, object_key: &str) -> String {
        if self.public_url.is_empty() {
            object_key.to_string()
        } else {
            format!("{}/{}", self.public_url, object_key.trim_start_matches('/'))
        }
    }

    pub async fn public_asset_url(&self, object_key: &str) -> Option<String> {
        if !self.public_url.is_empty() {
            Some(format!("{}/{}", self.public_url, object_key.trim_start_matches('/')))
        } else {
            self.presign_get(object_key).await.ok()
        }
    }

    pub async fn delete_object(&self, object_key: &str) -> Result<(), AppError> {
        let Some(client) = self.client.as_ref() else {
            return Ok(());
        };
        client
            .delete_object()
            .bucket(&self.bucket)
            .key(object_key)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("R2 delete failed: {e}")))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_mime_and_size_per_context() {
        let id = Uuid::new_v4();

        // Menu product: jpeg/png/webp up to 5MB
        assert!(R2Service::validate_upload(UploadContext::MenuProduct(id), "image/webp", 5 * 1024 * 1024).is_ok());
        assert!(R2Service::validate_upload(UploadContext::MenuProduct(id), "application/pdf", 1024).is_err());
        assert!(R2Service::validate_upload(UploadContext::MenuProduct(id), "image/jpeg", 5 * 1024 * 1024 + 1).is_err());

        // Store QRIS: jpeg/png/webp up to 2MB
        assert!(R2Service::validate_upload(UploadContext::StoreQris(id), "image/png", 512 * 1024).is_ok());
        assert!(R2Service::validate_upload(UploadContext::StoreQris(id), "image/jpeg", 1024).is_ok());
        assert!(R2Service::validate_upload(UploadContext::StoreQris(id), "image/png", 5 * 1024 * 1024).is_ok());
        assert!(R2Service::validate_upload(UploadContext::StoreQris(id), "image/webp", 1024).is_err());
        assert!(R2Service::validate_upload(UploadContext::StoreQris(id), "image/png", 5 * 1024 * 1024 + 1).is_err());

        // Order & Dispute proofs: jpeg/png up to 5MB
        assert!(R2Service::validate_upload(UploadContext::OrderProof(id), "image/jpeg", 5 * 1024 * 1024).is_ok());
        assert!(R2Service::validate_upload(UploadContext::DisputeProof(id), "image/webp", 1024).is_err());
        assert!(R2Service::validate_upload(UploadContext::OrderProof(id), "image/png", 5 * 1024 * 1024 + 1).is_err());

        // Billing proof: jpeg/png/pdf up to 3MB
        assert!(R2Service::validate_upload(UploadContext::BillingProof(id), "application/pdf", 3 * 1024 * 1024).is_ok());
        assert!(R2Service::validate_upload(UploadContext::BillingProof(id), "application/pdf", 3 * 1024 * 1024 + 1).is_err());
    }

    #[test]
    fn builds_expected_key_prefixes() {
        let id = Uuid::new_v4();
        assert!(UploadContext::MenuProduct(id).build_object_key("image/webp").starts_with(&format!("menu/{id}/")));
        assert!(UploadContext::StoreQris(id).build_object_key("image/png").starts_with(&format!("qris/{id}/")));
        assert!(UploadContext::OrderProof(id).build_object_key("image/jpeg").starts_with(&format!("proofs/orders/{id}/")));
        assert!(UploadContext::DisputeProof(id).build_object_key("image/png").starts_with(&format!("proofs/disputes/{id}/")));
        assert!(UploadContext::BillingProof(id).build_object_key("application/pdf").starts_with(&format!("billing/{id}/")));
    }

    #[test]
    fn rejects_zero_bytes_and_normalizes_mime() {
        let id = Uuid::new_v4();
        assert!(R2Service::validate_upload(UploadContext::MenuProduct(id), "image/png", 0).is_err());
        assert_eq!(
            R2Service::validate_upload(UploadContext::MenuProduct(id), " IMAGE/WEBP ", 2048).unwrap(),
            "image/webp"
        );
    }

    #[test]
    fn detects_placeholders_and_normalizes_endpoint() {
        assert_eq!(
            normalize_endpoint("https://<account_id>.r2.cloudflarestorage.com", "dadarmercon"),
            None
        );
        assert_eq!(
            normalize_endpoint(
                "https://e58fdd48741b0898546c630c865ba386.r2.cloudflarestorage.com/dadarmercon/",
                "dadarmercon"
            ),
            Some("https://e58fdd48741b0898546c630c865ba386.r2.cloudflarestorage.com".into())
        );

        let mut cfg = AppConfig {
            bind_addr: "127.0.0.1:8080".into(),
            database_url: "postgres://localhost/test".into(),
            db_max_connections: 16,
            redis_url: "redis://127.0.0.1:6379".into(),
            redis_channel: "dadarmercon:events".into(),
            jwt_secret: "test".into(),
            jwt_expires_secs: 3600,
            r2_endpoint: "https://<account_id>.r2.cloudflarestorage.com".into(),
            r2_access_key_id: "your-access-key".into(),
            r2_secret_access_key: "your-secret-key".into(),
            r2_bucket_name: "dadarmercon".into(),
            r2_public_url: "https://pub-xxx.r2.dev".into(),
            r2_key_prefix: String::new(),
            vapid_public_key: String::new(),
            vapid_private_key: String::new(),
            vapid_subject: "mailto:test@example.com".into(),
            cors_origin: "http://localhost:3000".into(),
        };
        assert!(!R2Service::new(&cfg).is_configured());

        cfg.r2_endpoint = "https://e58fdd48741b0898546c630c865ba386.r2.cloudflarestorage.com/dadarmercon".into();
        cfg.r2_access_key_id = "real_key".into();
        cfg.r2_secret_access_key = "real_secret".into();
        cfg.r2_key_prefix = "/staging/".into();
        let svc = R2Service::new(&cfg);
        assert!(svc.is_configured());
        assert_eq!(svc.prefixed_key("proofs/orders/1/a.jpg"), "staging/proofs/orders/1/a.jpg");
        assert!(svc.matches_prefix("staging/proofs/orders/1/a.jpg", "proofs/orders/1/"));
        assert!(!svc.matches_prefix("proofs/orders/1/a.jpg", "proofs/orders/1/"));
    }
}

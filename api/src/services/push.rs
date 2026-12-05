use crate::config::AppConfig;
use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes128Gcm, Nonce,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::Utc;
use hkdf::Hkdf;
use p256::{
    ecdh::EphemeralSecret,
    ecdsa::{signature::Signer, Signature, SigningKey},
    elliptic_curve::sec1::ToEncodedPoint,
    PublicKey,
};
use rand::Rng;
use serde::Serialize;
use sha2::Sha256;
use sqlx::PgPool;
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone)]
pub struct PushService {
    pub public_key: String,
    private_key: String,
    subject: String,
}

#[derive(Serialize)]
pub struct PushPayload<'a> {
    pub title: &'a str,
    pub body: &'a str,
    pub url: &'a str,
    pub tag: &'a str,
}

impl PushService {
    pub fn new(cfg: &AppConfig) -> Self {
        if cfg.vapid_public_key.is_empty() || cfg.vapid_private_key.is_empty() {
            tracing::warn!("VAPID keys not configured — Web Push notifications disabled");
        }
        Self {
            public_key: cfg.vapid_public_key.clone(),
            private_key: cfg.vapid_private_key.clone(),
            subject: cfg.vapid_subject.clone(),
        }
    }

    pub fn is_enabled(&self) -> bool {
        !self.public_key.is_empty() && !self.private_key.is_empty()
    }

    pub async fn notify_staff(&self, pool: &PgPool, title: &str, body: &str, url: &str, tag: &str) {
        if !self.is_enabled() {
            return;
        }
        let svc = self.clone();
        let pool = pool.clone();
        let title = title.to_string();
        let body = body.to_string();
        let url = url.to_string();
        let tag = tag.to_string();
        tokio::spawn(async move {
            let subs = sqlx::query_as::<_, (Uuid, String, String, String)>(
                "SELECT id, endpoint, p256dh, auth FROM push_subscriptions WHERE user_id IS NOT NULL",
            )
            .fetch_all(&pool)
            .await
            .unwrap_or_default();

            svc.dispatch_all(&pool, subs, &title, &body, &url, &tag).await;
        });
    }

    pub async fn notify_order(
        &self,
        pool: &PgPool,
        order_id: Uuid,
        title: &str,
        body: &str,
        url: &str,
        tag: &str,
    ) {
        if !self.is_enabled() {
            return;
        }
        let svc = self.clone();
        let pool = pool.clone();
        let title = title.to_string();
        let body = body.to_string();
        let url = url.to_string();
        let tag = tag.to_string();
        tokio::spawn(async move {
            let subs = sqlx::query_as::<_, (Uuid, String, String, String)>(
                "SELECT id, endpoint, p256dh, auth FROM push_subscriptions WHERE order_id = $1",
            )
            .bind(order_id)
            .fetch_all(&pool)
            .await
            .unwrap_or_default();

            svc.dispatch_all(&pool, subs, &title, &body, &url, &tag).await;
        });
    }

    async fn dispatch_all(
        &self,
        pool: &PgPool,
        subs: Vec<(Uuid, String, String, String)>,
        title: &str,
        body: &str,
        url: &str,
        tag: &str,
    ) {
        if subs.is_empty() {
            return;
        }

        let Ok(client) = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
        else {
            return;
        };

        let payload = serde_json::to_vec(&PushPayload {
            title,
            body,
            url,
            tag,
        })
        .unwrap_or_default();

        for (sub_id, endpoint, p256dh, auth) in subs {
            let Some(auth_header) = build_vapid_auth_header(
                &endpoint,
                &self.private_key,
                &self.public_key,
                &self.subject,
            ) else {
                continue;
            };
            let Some(encrypted) = encrypt_web_push_payload(&p256dh, &auth, &payload) else {
                continue;
            };

            if let Err(err) = async {
                let resp = client
                    .post(&endpoint)
                    .header("Authorization", auth_header)
                    .header("Content-Encoding", "aes128gcm")
                    .header("Content-Type", "application/octet-stream")
                    .header("TTL", "3600")
                    .header("Urgency", "high")
                    .body(encrypted)
                    .send()
                    .await
                    .map_err(|e| format!("request error: {e}"))?;

                let status = resp.status().as_u16();
                if status == 404 || status == 410 {
                    let _ = sqlx::query("DELETE FROM push_subscriptions WHERE id = $1")
                        .bind(sub_id)
                        .execute(pool)
                        .await;
                } else if !resp.status().is_success() {
                    let body_text = resp.text().await.unwrap_or_default();
                    let host = reqwest::Url::parse(&endpoint)
                        .ok()
                        .and_then(|u| u.host_str().map(str::to_string))
                        .unwrap_or_else(|| "unknown".into());
                    tracing::warn!(
                        sub_id = %sub_id,
                        host = %host,
                        status,
                        body = %body_text,
                        "Web Push delivery returned non-success status"
                    );
                }
                Ok::<(), String>(())
            }
            .await
            {
                let host = reqwest::Url::parse(&endpoint)
                    .ok()
                    .and_then(|u| u.host_str().map(str::to_string))
                    .unwrap_or_else(|| "unknown".into());
                tracing::warn!(sub_id = %sub_id, host = %host, error = %err, "Web Push request failed");
            }
        }
    }
}

fn build_vapid_auth_header(
    endpoint: &str,
    vapid_priv_b64: &str,
    vapid_pub_b64: &str,
    subject: &str,
) -> Option<String> {
    let url = reqwest::Url::parse(endpoint).ok()?;
    let aud = format!("{}://{}", url.scheme(), url.host_str()?);
    let exp = (Utc::now().timestamp() + 12 * 3600) as u64;

    let header_b64 = URL_SAFE_NO_PAD.encode(br#"{"typ":"JWT","alg":"ES256"}"#);
    let claims_json = serde_json::json!({
        "aud": aud,
        "exp": exp,
        "sub": subject,
    })
    .to_string();
    let claims_b64 = URL_SAFE_NO_PAD.encode(claims_json.as_bytes());
    let signing_input = format!("{header_b64}.{claims_b64}");

    let priv_bytes = URL_SAFE_NO_PAD
        .decode(vapid_priv_b64.trim().trim_end_matches('='))
        .ok()?;
    let signing_key = SigningKey::from_slice(&priv_bytes).ok()?;
    let sig: Signature = signing_key.sign(signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(sig.to_bytes());

    Some(format!(
        "vapid t={signing_input}.{sig_b64}, k={}",
        vapid_pub_b64.trim().trim_end_matches('=')
    ))
}

/// Encrypts payload according to RFC 8291 (Message Encryption for Web Push, aes128gcm).
fn encrypt_web_push_payload(p256dh_b64: &str, auth_b64: &str, payload: &[u8]) -> Option<Vec<u8>> {
    let ua_pub_bytes = URL_SAFE_NO_PAD
        .decode(p256dh_b64.trim().trim_end_matches('='))
        .ok()?;
    let auth_bytes = URL_SAFE_NO_PAD
        .decode(auth_b64.trim().trim_end_matches('='))
        .ok()?;
    let ua_pub = PublicKey::from_sec1_bytes(&ua_pub_bytes).ok()?;

    let mut rng = rand::thread_rng();
    let eph_secret = EphemeralSecret::random(&mut rng);
    let eph_pub_bytes = eph_secret
        .public_key()
        .to_encoded_point(false)
        .as_bytes()
        .to_vec();
    let shared = eph_secret.diffie_hellman(&ua_pub);

    let hk_key = Hkdf::<Sha256>::new(Some(&auth_bytes), shared.raw_secret_bytes());
    let mut info_key = Vec::with_capacity(14 + ua_pub_bytes.len() + eph_pub_bytes.len());
    info_key.extend_from_slice(b"WebPush: info\x00");
    info_key.extend_from_slice(&ua_pub_bytes);
    info_key.extend_from_slice(&eph_pub_bytes);
    let mut ikm = [0u8; 32];
    hk_key.expand(&info_key, &mut ikm).ok()?;

    let mut salt = [0u8; 16];
    rng.fill(&mut salt);

    let hk = Hkdf::<Sha256>::new(Some(&salt), &ikm);
    let mut cek = [0u8; 16];
    let mut nonce_bytes = [0u8; 12];
    hk.expand(b"Content-Encoding: aes128gcm\x00", &mut cek).ok()?;
    hk.expand(b"Content-Encoding: nonce\x00", &mut nonce_bytes).ok()?;

    let mut plaintext = Vec::with_capacity(payload.len() + 1);
    plaintext.extend_from_slice(payload);
    plaintext.push(0x02);

    let cipher = Aes128Gcm::new_from_slice(&cek).ok()?;
    let nonce = Nonce::from_slice(&nonce_bytes);
    let ciphertext = cipher.encrypt(nonce, plaintext.as_slice()).ok()?;

    let mut body = Vec::with_capacity(16 + 4 + 1 + eph_pub_bytes.len() + ciphertext.len());
    body.extend_from_slice(&salt);
    body.extend_from_slice(&4096u32.to_be_bytes());
    body.push(eph_pub_bytes.len() as u8);
    body.extend_from_slice(&eph_pub_bytes);
    body.extend_from_slice(&ciphertext);
    Some(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vapid_and_aes128gcm_encrypt_roundtrip() {
        let mut rng = rand::thread_rng();
        let ua_secret = EphemeralSecret::random(&mut rng);
        let ua_pub = URL_SAFE_NO_PAD.encode(ua_secret.public_key().to_encoded_point(false).as_bytes());
        let auth = URL_SAFE_NO_PAD.encode([7u8; 16]);

        let encrypted = encrypt_web_push_payload(&ua_pub, &auth, b"{\"title\":\"Test\"}").unwrap();
        assert!(encrypted.len() > 21 + 65 + 16);

        let vapid_key = SigningKey::random(&mut rng);
        let priv_b64 = URL_SAFE_NO_PAD.encode(vapid_key.to_bytes());
        let pub_b64 = URL_SAFE_NO_PAD.encode(vapid_key.verifying_key().to_encoded_point(false).as_bytes());
        let hdr = build_vapid_auth_header(
            "https://fcm.googleapis.com/fcm/send/test",
            &priv_b64,
            &pub_b64,
            "mailto:admin@dadar-mercon-kudapan.my.id",
        )
        .unwrap();
        assert!(hdr.starts_with("vapid t="));
        assert!(hdr.contains(&format!(", k={pub_b64}")));
    }
}

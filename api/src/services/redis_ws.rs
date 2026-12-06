use actix_web::{web, HttpRequest, HttpResponse};
use futures_util::StreamExt;
use redis::AsyncCommands;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::broadcast;

const DEFAULT_REDIS_CHANNEL: &str = "dadarmercon:events";

#[derive(Clone)]
pub struct RealtimeHub {
    redis: redis::Client,
    channel: String,
    tx: broadcast::Sender<String>,
}

#[derive(Serialize)]
struct WsEnvelope<'a> {
    event: &'a str,
    payload: Value,
    ts: i64,
}

impl RealtimeHub {
    pub fn new(redis_url: &str, channel: &str) -> Result<Self, redis::RedisError> {
        let redis = redis::Client::open(redis_url)?;
        let (tx, _) = broadcast::channel(256);
        let trimmed = channel.trim();
        let channel = if trimmed.is_empty() {
            DEFAULT_REDIS_CHANNEL.to_string()
        } else {
            trimmed.to_string()
        };
        let hub = Self { redis, channel, tx };
        hub.spawn_redis_subscriber();
        Ok(hub)
    }

    fn spawn_redis_subscriber(&self) {
        let client = self.redis.clone();
        let channel = self.channel.clone();
        let tx = self.tx.clone();
        tokio::spawn(async move {
            loop {
                match client.get_async_pubsub().await {
                    Ok(mut pubsub) => {
                        if let Err(e) = pubsub.subscribe(&channel).await {
                            tracing::error!("Redis subscribe error ({channel}): {e}");
                            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                            continue;
                        }
                        tracing::info!("Redis Pub/Sub subscribed to {channel}");
                        let mut stream = pubsub.on_message();
                        while let Some(msg) = stream.next().await {
                            if let Ok(payload) = msg.get_payload::<String>() {
                                let _ = tx.send(payload);
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!("Redis pubsub connection failed: {e}");
                        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                    }
                }
            }
        });
    }

    pub async fn publish(&self, event: &str, payload: Value) {
        let env = WsEnvelope {
            event,
            payload,
            ts: chrono::Utc::now().timestamp_millis(),
        };
        let Ok(json) = serde_json::to_string(&env) else {
            return;
        };

        if let Ok(mut conn) = self.redis.get_multiplexed_async_connection().await {
            let res: Result<(), redis::RedisError> = conn.publish(&self.channel, &json).await;
            if let Err(e) = res {
                tracing::warn!("Redis publish failed (fallback local broadcast): {e}");
                let _ = self.tx.send(json);
            }
        } else {
            let _ = self.tx.send(json);
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<String> {
        self.tx.subscribe()
    }
}

pub async fn ws_handler(
    req: HttpRequest,
    stream: web::Payload,
    hub: web::Data<RealtimeHub>,
) -> Result<HttpResponse, actix_web::Error> {
    let (res, mut session, mut msg_stream) = actix_ws::handle(&req, stream)?;
    let mut rx = hub.subscribe();

    actix_web::rt::spawn(async move {
        loop {
            tokio::select! {
                Ok(text) = rx.recv() => {
                    if session.text(text).await.is_err() {
                        break;
                    }
                }
                msg = msg_stream.next() => {
                    match msg {
                        Some(Ok(actix_ws::Message::Ping(bytes))) => {
                            if session.pong(&bytes).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(actix_ws::Message::Close(_))) | None => break,
                        _ => {}
                    }
                }
            }
        }
        let _ = session.close(None).await;
    });

    Ok(res)
}

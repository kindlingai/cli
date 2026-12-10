use crate::PROTOCOL_VERSION;
use futures_util::{SinkExt, StreamExt};
use http::HeaderValue;
use http::header::AUTHORIZATION;
use std::sync::{Arc, Once};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const WS_BACKOFF_SECS: [u64; 5] = [5, 10, 20, 40, 60];
const WS_PING_INTERVAL: Duration = Duration::from_secs(30);
const WS_PONG_TIMEOUT: Duration = Duration::from_secs(10);

static RUSTLS_CRYPTO_INIT: Once = Once::new();

/// Ensures a default rustls CryptoProvider (`ring`) is installed once before any TLS connect.
#[allow(deprecated)]
pub fn ensure_rustls_provider() {
    RUSTLS_CRYPTO_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsConfig {
    pub portal_url: String,
    pub token: String,
}

/// Converts a portal HTTP(S) base URL to the WebSocket wake-up endpoint URL.
pub fn portal_ws_url(portal_url: &str) -> Option<String> {
    let trimmed = portal_url.trim().trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        Some(format!("wss://{rest}/api/v1/agent/ws"))
    } else {
        trimmed
            .strip_prefix("http://")
            .map(|rest| format!("ws://{rest}/api/v1/agent/ws"))
    }
}

/// Runs the instant-control WebSocket wake-up loop.
/// Holds a single WebSocket connection while `cfg_rx` carries `Some(WsConfig)`,
/// disconnects immediately on `None` or shutdown, and calls `wake_notify.notify_one()`
/// whenever a text `"sync"` message arrives.
pub async fn run_ws_client(
    mut cfg_rx: watch::Receiver<Option<WsConfig>>,
    wake_notify: Arc<Notify>,
    mut shutdown: watch::Receiver<bool>,
) {
    ensure_rustls_provider();
    let mut backoff_idx: usize = 0;

    loop {
        if *shutdown.borrow() {
            return;
        }

        let current_cfg = cfg_rx.borrow_and_update().clone();
        let Some(cfg) = current_cfg else {
            backoff_idx = 0;
            tokio::select! {
                res = cfg_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
            }
            continue;
        };

        let Some(ws_url) = portal_ws_url(&cfg.portal_url) else {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(60)) => {}
                res = cfg_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
            }
            continue;
        };

        let Ok(mut req) = ws_url.into_client_request() else {
            return;
        };
        if let Ok(auth) = HeaderValue::from_str(&format!("Bearer {}", cfg.token)) {
            req.headers_mut().insert(AUTHORIZATION, auth);
        }
        req.headers_mut().insert(
            "X-Protocol-Version",
            HeaderValue::from_static(PROTOCOL_VERSION),
        );

        let connect_res = tokio::select! {
            res = connect_async(req) => Some(res),
            res = cfg_rx.changed() => {
                if res.is_err() {
                    return;
                }
                None
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return;
                }
                None
            }
        };

        let Some(connect_res) = connect_res else {
            backoff_idx = 0;
            continue;
        };

        match connect_res {
            Ok((mut ws_stream, _)) => {
                backoff_idx = 0;
                let mut ping_interval =
                    tokio::time::interval_at(Instant::now() + WS_PING_INTERVAL, WS_PING_INTERVAL);
                let mut pong_deadline: Option<Instant> = None;

                let mut config_changed = false;

                loop {
                    tokio::select! {
                        msg_opt = ws_stream.next() => {
                            match msg_opt {
                                Some(Ok(Message::Text(text))) => {
                                    match text.trim() {
                                        "sync" => wake_notify.notify_one(),
                                        "pong" => pong_deadline = None,
                                        "ping"
                                            if ws_stream
                                                .send(Message::Text("pong".into()))
                                                .await
                                                .is_err() =>
                                        {
                                            break;
                                        }
                                        _ => {}
                                    }
                                }
                                Some(Ok(Message::Ping(payload))) => {
                                    if ws_stream.send(Message::Pong(payload)).await.is_err() {
                                        break;
                                    }
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    pong_deadline = None;
                                }
                                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                                    break;
                                }
                                Some(Ok(_)) => {}
                            }
                        }
                        _ = ping_interval.tick() => {
                            if pong_deadline.is_some() {
                                // Previous ping was not answered in time.
                                let _ = ws_stream.close(None).await;
                                break;
                            }
                            if ws_stream.send(Message::Text("ping".into())).await.is_err() {
                                break;
                            }
                            pong_deadline = Some(Instant::now() + WS_PONG_TIMEOUT);
                        }
                        _ = async {
                            match pong_deadline {
                                Some(deadline) => tokio::time::sleep_until(deadline).await,
                                None => std::future::pending::<()>().await,
                            }
                        } => {
                            let _ = ws_stream.close(None).await;
                            break;
                        }
                        res = cfg_rx.changed() => {
                            if res.is_err() {
                                let _ = ws_stream.close(None).await;
                                return;
                            }
                            if cfg_rx.borrow().as_ref() != Some(&cfg) {
                                config_changed = true;
                                let _ = ws_stream.close(None).await;
                                break;
                            }
                        }
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                let _ = ws_stream.close(None).await;
                                return;
                            }
                        }
                    }
                }

                if config_changed {
                    backoff_idx = 0;
                    continue;
                }
            }
            Err(err) => {
                eprintln!("kindling: ws connect failed: {err}");
            }
        }

        // Backoff before reconnecting (5, 10, 20, 40, 60 s).
        let delay_s = WS_BACKOFF_SECS[backoff_idx.min(WS_BACKOFF_SECS.len() - 1)];
        backoff_idx = backoff_idx.saturating_add(1);

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(delay_s)) => {}
            res = cfg_rx.changed() => {
                if res.is_err() {
                    return;
                }
                backoff_idx = 0;
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_http_and_https_to_ws_urls() {
        assert_eq!(
            portal_ws_url("https://app.kindlingai.dev/").as_deref(),
            Some("wss://app.kindlingai.dev/api/v1/agent/ws")
        );
        assert_eq!(
            portal_ws_url("http://127.0.0.1:8798").as_deref(),
            Some("ws://127.0.0.1:8798/api/v1/agent/ws")
        );
        assert_eq!(portal_ws_url("ftp://example.com"), None);
    }
}

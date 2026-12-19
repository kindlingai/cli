use crate::{DaemonProc, PortalSync, fake_tesserax_bin, pick_free_port, temp_state_dir};

use bytes::Bytes;

use http::header::CONTENT_TYPE;

use http::{Method, Request, Response, StatusCode};

use http_body_util::{BodyExt, Full};

use hyper::body::Incoming;

use kindling::metrics::{MAX_UNSENT_BUCKETS_PER_INSTANCE, MetricsStore};

use kindling::proto::{DesiredInstance, DesiredSettings, DesiredState};

use reqwest::Client;

use serde_json::{Value, json};

use std::fs;

use std::path::{Path, PathBuf};

use std::sync::Arc;

use std::time::Duration;

use tokio::sync::{Mutex, watch};

#[derive(Clone)]
pub struct FakePortalState {
    pub sync: PortalSync,
    pub interval_s: u64,
    pub revoked: bool,
    pub sync_payloads: Vec<String>,
}

pub struct FakePortal {
    pub url: String,
    pub state: Arc<Mutex<FakePortalState>>,
    pub shutdown_tx: watch::Sender<bool>,
}

impl FakePortal {
    pub async fn start(initial_desired: DesiredState) -> Self {
        let state = Arc::new(Mutex::new(FakePortalState {
            sync: PortalSync::new(initial_desired),
            interval_s: 1,
            revoked: false,
            sync_payloads: Vec::new(),
        }));
        let (url, shutdown_tx) =
            crate::serve_portal("bind fake portal", false, &state, handle_portal_req).await;
        Self {
            url,
            state,
            shutdown_tx,
        }
    }

    pub async fn update_desired(&self, desired: DesiredState) {
        self.state.lock().await.sync.update(desired);
    }

    pub async fn set_revoked(&self, revoked: bool) {
        let mut st = self.state.lock().await;
        st.revoked = revoked;
    }

    pub async fn sync_count(&self) -> usize {
        self.state.lock().await.sync_payloads.len()
    }

    pub async fn sync_payloads(&self) -> Vec<String> {
        self.state.lock().await.sync_payloads.clone()
    }

    pub fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

async fn handle_portal_req(
    state: Arc<Mutex<FakePortalState>>,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if req
        .headers()
        .get("X-Protocol-Version")
        .and_then(|v| v.to_str().ok())
        != Some("1")
    {
        return portal_json(
            StatusCode::UPGRADE_REQUIRED,
            &json!({"error": "unsupported"}),
        );
    }

    let body_bytes = req
        .into_body()
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();

    if method == Method::POST && path == "/api/v1/device/code" {
        return portal_json(
            StatusCode::OK,
            &json!({
                "device_code": "dev-code-1234",
                "user_code": "BCDE-FGHJ",
                "verification_uri": "http://127.0.0.1/link",
                "verification_uri_complete": "http://127.0.0.1/link?code=BCDE-FGHJ",
                "expires_in": 900,
                "interval": 1
            }),
        );
    }

    if method == Method::POST && path == "/api/v1/device/token" {
        let st = state.lock().await;
        if st.revoked {
            return portal_json(
                StatusCode::BAD_REQUEST,
                &json!({"error": "authorization_pending"}),
            );
        }
        return portal_json(
            StatusCode::OK,
            &json!({
                "machine_id": "m_test1234",
                "machine_token": "kdm_test_token_value"
            }),
        );
    }

    if method == Method::POST && path == "/api/v1/agent/sync" {
        let raw_str = String::from_utf8_lossy(&body_bytes).into_owned();
        let parsed: Value = serde_json::from_str(&raw_str).unwrap_or(Value::Null);
        let applied_gen = parsed
            .get("applied_generation")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);

        let mut st = state.lock().await;
        st.sync_payloads.push(raw_str);

        if st.revoked {
            return portal_json(
                StatusCode::UNAUTHORIZED,
                &json!({"error": "machine_revoked"}),
            );
        }

        let resp = st.sync.response(applied_gen, st.interval_s);
        return portal_json(StatusCode::OK, &resp);
    }

    portal_json(StatusCode::NOT_FOUND, &json!({"error": "not found"}))
}

fn portal_json<T: serde::Serialize>(status: StatusCode, val: &T) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(val).unwrap())))
        .unwrap()
}

pub fn launch_daemon(state_dir: &Path, portal_url: &str, tesserax: &Path) -> DaemonProc {
    crate::spawn_daemon(
        crate::kindling_bin(),
        state_dir,
        portal_url,
        tesserax,
        &[],
        #[cfg(not(unix))]
        false,
    )
}

pub fn sample_instance(id: &str, name: &str, start_seq: u64) -> DesiredInstance {
    crate::sample_instance(id, name, start_seq, 8192)
}

pub async fn wait_for_models(client: &Client, proxy_port: u16, expected_models: &[&str]) {
    crate::wait_for_models(
        client,
        proxy_port,
        expected_models,
        Duration::from_secs(20),
        Duration::from_millis(100),
    )
    .await;
}

pub async fn fill_buckets(store: &MetricsStore, base_s: u64) {
    for i in 0..(MAX_UNSENT_BUCKETS_PER_INSTANCE as u64 + 10) {
        let t_ms = (base_s + i * 300 + 10) * 1000;
        store.begin_busy("inst00000001", t_ms).await;
        store.end_busy("inst00000001", t_ms + 120).await;
        store
            .end_request(
                "inst00000001",
                "/v1/chat/completions",
                200,
                120,
                Some(40),
                Some("key_1a2b3c4d"),
                t_ms + 120,
            )
            .await;
    }
    let flush_ms = (base_s + (MAX_UNSENT_BUCKETS_PER_INSTANCE as u64 + 12) * 300) * 1000;
    store.flush_and_scrape(flush_ms).await;
}

pub fn linked_state(label: &str, id: &str, model: &str) -> (PathBuf, u16, PathBuf, DesiredState) {
    let state_dir = temp_state_dir(label);
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();
    fs::write(state_dir.join("token"), "kdm_test_token\n").unwrap();
    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * (1u64 << 30),
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![sample_instance(id, model, 1)],
        remove_weights: vec![],
        ..Default::default()
    };
    (state_dir, proxy_port, tesserax, initial)
}

pub async fn start_daemon(
    dir: &Path,
    url: &str,
    bin: &Path,
    port: u16,
    model: &str,
) -> (DaemonProc, Client) {
    let daemon = launch_daemon(dir, url, bin);
    let client = Client::builder().no_proxy().build().unwrap();
    wait_for_models(&client, port, &[model]).await;
    (daemon, client)
}

pub async fn start_linked(
    label: &str,
    id: &str,
    model: &str,
) -> (PathBuf, u16, FakePortal, DaemonProc, Client) {
    let (dir, port, bin, initial) = linked_state(label, id, model);
    let portal = FakePortal::start(initial).await;
    let (daemon, client) = start_daemon(&dir, &portal.url, &bin, port, model).await;
    (dir, port, portal, daemon, client)
}

use crate::{DaemonProc, PortalSync, fake_tesserax_bin};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{
    AUTHORIZATION, CONNECTION, CONTENT_TYPE, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, UPGRADE,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use kindling::proto::{
    DesiredInstance, DesiredSettings, DesiredState, DesiredTuneJob, InstanceKnobs,
};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc, watch};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
pub const TEST_TOKEN: &str = "kdm_tune_test_token";

pub fn sample_recipe(name: &str) -> String {
    format!(
        r#"name = "{name}"
about = "Tune test recipe for {name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
max_model_len = 8192
slots = 4
"#
    )
}

pub fn sample_instance(id: &str, name: &str, start_seq: u64) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq,
        catalog_id: format!("cat-{name}"),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: sample_recipe(name),
        recipe_json: None,
        budget_bytes: 2 * (1u64 << 30),
        disk_bytes: 1024,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    }
}

pub fn sample_tune_job(run_id: &str, name: &str, pause_running: bool) -> DesiredTuneJob {
    DesiredTuneJob {
        run_id: run_id.to_string(),
        catalog_id: format!("cat-{name}"),
        revision: 1,
        profile: None,
        recipe_toml: sample_recipe(name),
        recipe_json: None,
        knobs: Some(InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(4),
            served_model_name: None,
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        }),
        preset: "quick".to_string(),
        regimes: vec!["auto".to_string()],
        stages: vec![
            "rules".to_string(),
            "launch".to_string(),
            "shape".to_string(),
        ],
        max_seconds: Some(300),
        max_trials: Some(10),
        allow_lossy: false,
        pause_running,
        ws_path: format!("/api/v1/agent/tune/{run_id}/ws"),
        finish_path: format!("/api/v1/agent/tune/{run_id}/finish"),
    }
}

pub struct MockTunePortalState {
    pub sync: PortalSync,
    pub sync_payloads: Vec<Value>,
    pub ws_frames: Vec<Value>,
    pub ws_connections: usize,
    pub drop_first_ws_after_init: bool,
    pub finish_payloads: Vec<Value>,
    pub finish_fail_first_n: usize,
    pub finish_auto_applied: bool,
    pub ws_send_tx: Option<mpsc::UnboundedSender<String>>,
}

pub struct MockTunePortal {
    pub url: String,
    pub state: Arc<Mutex<MockTunePortalState>>,
    pub shutdown_tx: watch::Sender<bool>,
}

impl MockTunePortal {
    pub async fn start(initial_desired: DesiredState) -> Self {
        let state = Arc::new(Mutex::new(MockTunePortalState {
            sync: PortalSync::new(initial_desired),
            sync_payloads: Vec::new(),
            ws_frames: Vec::new(),
            ws_connections: 0,
            drop_first_ws_after_init: false,
            finish_payloads: Vec::new(),
            finish_fail_first_n: 0,
            finish_auto_applied: true,
            ws_send_tx: None,
        }));
        let (url, shutdown_tx) =
            crate::serve_portal("bind mock tune portal", true, &state, handle_mock_portal).await;
        Self {
            url,
            state,
            shutdown_tx,
        }
    }

    async fn update_desired(&self, desired: DesiredState) {
        self.state.lock().await.sync.update(desired);
    }

    pub async fn send_ws_cancel(&self) -> bool {
        let tx = self.state.lock().await.ws_send_tx.clone();
        if let Some(tx) = tx {
            tx.send(json!({ "type": "cancel" }).to_string()).is_ok()
        } else {
            false
        }
    }

    pub async fn ws_frames(&self) -> Vec<Value> {
        self.state.lock().await.ws_frames.clone()
    }

    pub async fn ws_connections(&self) -> usize {
        self.state.lock().await.ws_connections
    }

    pub async fn finish_payloads(&self) -> Vec<Value> {
        self.state.lock().await.finish_payloads.clone()
    }

    pub async fn sync_payloads(&self) -> Vec<Value> {
        self.state.lock().await.sync_payloads.clone()
    }

    fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

impl Drop for MockTunePortal {
    fn drop(&mut self) {
        self.stop();
    }
}

fn portal_json<T: serde::Serialize>(status: StatusCode, val: &T) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(val).unwrap())))
        .unwrap()
}

async fn handle_mock_portal(
    state: Arc<Mutex<MockTunePortalState>>,
    mut req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if req
        .headers()
        .get("X-Protocol-Version")
        .and_then(|v| v.to_str().ok())
        != Some("1")
    {
        return portal_json(StatusCode::UPGRADE_REQUIRED, &json!({"error": "bad proto"}));
    }

    let expected_auth = format!("Bearer {TEST_TOKEN}");
    if req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some(expected_auth.as_str())
    {
        return portal_json(StatusCode::UNAUTHORIZED, &json!({"error": "unauthorized"}));
    }

    // WebSocket upgrade for TuneHub: /api/v1/agent/tune/:runId/ws
    if method == Method::GET && path.starts_with("/api/v1/agent/tune/") && path.ends_with("/ws") {
        let is_ws = req
            .headers()
            .get(UPGRADE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
        let Some(ws_key) = req
            .headers()
            .get(SEC_WEBSOCKET_KEY)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
        else {
            return portal_json(StatusCode::BAD_REQUEST, &json!({"error": "missing key"}));
        };
        if !is_ws {
            return portal_json(StatusCode::UPGRADE_REQUIRED, &json!({"error": "upgrade"}));
        }

        let accept = derive_accept_key(ws_key.as_bytes());
        let upgrade_fut = hyper::upgrade::on(&mut req);
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            let Ok(upgraded) = upgrade_fut.await else {
                return;
            };
            let mut ws =
                WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None).await;
            let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
            let (conn_num, drop_first) = {
                let mut guard = st.lock().await;
                guard.ws_connections += 1;
                guard.ws_send_tx = Some(out_tx);
                (guard.ws_connections, guard.drop_first_ws_after_init)
            };

            loop {
                tokio::select! {
                    msg = ws.next() => {
                        match msg {
                            Some(Ok(Message::Text(text))) => {
                                let trimmed = text.trim();
                                if trimmed == "ping" {
                                    let _ = ws.send(Message::Text("pong".into())).await;
                                    continue;
                                }
                                if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
                                    let is_init = val.get("kind").and_then(Value::as_str) == Some("init");
                                    st.lock().await.ws_frames.push(val);
                                    if drop_first && conn_num == 1 && is_init {
                                        // Simulate abrupt mid-run WS disconnect.
                                        let _ = ws.close(None).await;
                                        break;
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(p))) => {
                                let _ = ws.send(Message::Pong(p)).await;
                            }
                            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                            _ => {}
                        }
                    }
                    out_opt = out_rx.recv() => {
                        match out_opt {
                            Some(txt) => {
                                if ws.send(Message::Text(txt)).await.is_err() {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            }
        });

        return Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(UPGRADE, "websocket")
            .header(CONNECTION, "Upgrade")
            .header(SEC_WEBSOCKET_ACCEPT, accept)
            .body(Full::new(Bytes::new()))
            .unwrap();
    }

    let body_bytes = req
        .into_body()
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();

    if method == Method::POST && path == "/api/v1/agent/sync" {
        let parsed: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
        let applied_gen = parsed
            .get("applied_generation")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let mut st = state.lock().await;
        st.sync_payloads.push(parsed);
        let resp = st.sync.response(applied_gen, 1);
        return portal_json(StatusCode::OK, &resp);
    }

    if method == Method::POST
        && path.starts_with("/api/v1/agent/tune/")
        && path.ends_with("/finish")
    {
        let parsed: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
        let mut st = state.lock().await;
        if st.finish_fail_first_n > 0 {
            st.finish_fail_first_n -= 1;
            return portal_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "transient error"}),
            );
        }
        st.finish_payloads.push(parsed);
        // Like Portal, clear desired.tune and bump generation on finish.
        st.sync.finish_tune();
        let auto_applied = st.finish_auto_applied;
        return portal_json(
            StatusCode::OK,
            &json!({
                "ok": true,
                "auto_applied": auto_applied,
                "override_id": if auto_applied { Some("ov_test_1") } else { None },
            }),
        );
    }

    portal_json(StatusCode::NOT_FOUND, &json!({"error": "not found"}))
}

pub fn launch_daemon(
    state_dir: &Path,
    portal_url: &str,
    tesserax: &Path,
    extra_env: &[(&str, &str)],
) -> DaemonProc {
    fs::write(state_dir.join("token"), format!("{TEST_TOKEN}\n")).expect("write token");
    fs::write(state_dir.join("machine_id"), "m_tunetest\n").expect("write machine_id");

    crate::spawn_daemon(
        crate::kindling_bin(),
        state_dir,
        portal_url,
        tesserax,
        extra_env,
        #[cfg(not(unix))]
        true,
    )
}

pub async fn wait_for<F, Fut>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    tokio::time::timeout(timeout, async {
        loop {
            if pred().await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .is_ok()
}

pub fn latest_instance_state(syncs: &[Value], instance_id: &str) -> Option<String> {
    syncs
        .last()?
        .get("instances")?
        .as_array()?
        .iter()
        .find_map(|inst| {
            if inst.get("instance_id")?.as_str() == Some(instance_id) {
                inst.get("state")?.as_str().map(str::to_string)
            } else {
                None
            }
        })
}

pub fn tune_state(
    port: u16,
    instances: Vec<DesiredInstance>,
    tune: Option<DesiredTuneJob>,
) -> DesiredState {
    DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port,
            ..Default::default()
        },
        instances,
        tune,
        ..Default::default()
    }
}

pub fn start_pickup(state_dir: &Path, portal: &MockTunePortal, tune_log: &Path) -> DaemonProc {
    let fake_tx = fake_tesserax_bin();

    launch_daemon(
        state_dir,
        &portal.url,
        &fake_tx,
        &[
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/qwen-tune 512 B/1024 B 50%",
            ),
            ("FAKE_TUNE_DELAY_MS", "25"),
            ("FAKE_TUNE_LOG", tune_log.to_str().unwrap()),
        ],
    )
}

pub async fn start_retry(state_dir: &Path, portal: &MockTunePortal) -> DaemonProc {
    {
        let mut st = portal.state.lock().await;
        st.drop_first_ws_after_init = true;
        st.finish_fail_first_n = 2;
    }

    let fake_tx = fake_tesserax_bin();

    launch_daemon(
        state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_DELAY_MS", "350")],
    )
}

pub async fn dispatch_tune(
    portal: &MockTunePortal,
    port: u16,
    instance: DesiredInstance,
    job: DesiredTuneJob,
) {
    portal
        .update_desired(tune_state(port, vec![instance], Some(job)))
        .await;
}

pub async fn tune_portal(port: u16, job: DesiredTuneJob) -> MockTunePortal {
    MockTunePortal::start(tune_state(port, vec![], Some(job))).await
}

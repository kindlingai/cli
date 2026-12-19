use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{
    AUTHORIZATION, CONNECTION, CONTENT_TYPE, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, UPGRADE,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::proto::{
    DesiredInstance, DesiredSettings, DesiredState, DesiredTuneJob, InstanceKnobs, SyncResponse,
};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc, watch};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

const TEST_TOKEN: &str = "kdm_tune_test_token";

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kt-{prefix}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

fn pick_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN
        .get_or_init(|| {
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "test",
                "--offline",
                "-p",
                "kindling-components",
                "--no-run",
                "--test",
                "fake_tesserax",
                "--message-format=json",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"));
            if cfg!(not(debug_assertions)) {
                cmd.arg("--release");
            }
            let output = cmd.output().expect("invoke cargo to locate fake_tesserax");
            assert!(
                output.status.success(),
                "building fake_tesserax failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let Ok(val) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
                    && val
                        .get("target")
                        .and_then(|t| t.get("name"))
                        .and_then(|v| v.as_str())
                        == Some("fake_tesserax")
                    && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
                {
                    return PathBuf::from(exe);
                }
            }
            panic!("fake_tesserax executable not found");
        })
        .clone()
}

fn sample_recipe(name: &str) -> String {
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

fn sample_instance(id: &str, name: &str, start_seq: u64) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq,
        catalog_id: format!("cat-{name}"),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: sample_recipe(name),
        budget_bytes: 2 * (1u64 << 30),
        disk_bytes: 1024,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    }
}

fn sample_tune_job(run_id: &str, name: &str, pause_running: bool) -> DesiredTuneJob {
    DesiredTuneJob {
        run_id: run_id.to_string(),
        catalog_id: format!("cat-{name}"),
        revision: 1,
        profile: None,
        recipe_toml: sample_recipe(name),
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

struct MockTunePortalState {
    generation: u64,
    desired: DesiredState,
    sync_payloads: Vec<Value>,
    ws_frames: Vec<Value>,
    ws_connections: usize,
    drop_first_ws_after_init: bool,
    finish_payloads: Vec<Value>,
    finish_fail_first_n: usize,
    finish_auto_applied: bool,
    ws_send_tx: Option<mpsc::UnboundedSender<String>>,
}

struct MockTunePortal {
    url: String,
    state: Arc<Mutex<MockTunePortalState>>,
    shutdown_tx: watch::Sender<bool>,
}

impl MockTunePortal {
    async fn start(initial_desired: DesiredState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock tune portal");
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(MockTunePortalState {
            generation: 1,
            desired: initial_desired,
            sync_payloads: Vec::new(),
            ws_frames: Vec::new(),
            ws_connections: 0,
            drop_first_ws_after_init: false,
            finish_payloads: Vec::new(),
            finish_fail_first_n: 0,
            finish_auto_applied: true,
            ws_send_tx: None,
        }));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let st = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept_res = listener.accept() => {
                        let Ok((stream, _)) = accept_res else { continue; };
                        let st_conn = Arc::clone(&st);
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| {
                                let s = Arc::clone(&st_conn);
                                async move { Ok::<_, Infallible>(handle_mock_portal(s, req).await) }
                            });
                            let _ = auto::Builder::new(TokioExecutor::new())
                                .serve_connection_with_upgrades(io, svc)
                                .await;
                        });
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });

        Self {
            url: format!("http://127.0.0.1:{port}"),
            state,
            shutdown_tx,
        }
    }

    async fn update_desired(&self, desired: DesiredState) {
        let mut st = self.state.lock().await;
        st.generation += 1;
        st.desired = desired;
    }

    async fn send_ws_cancel(&self) -> bool {
        let tx = self.state.lock().await.ws_send_tx.clone();
        if let Some(tx) = tx {
            tx.send(json!({ "type": "cancel" }).to_string()).is_ok()
        } else {
            false
        }
    }

    async fn ws_frames(&self) -> Vec<Value> {
        self.state.lock().await.ws_frames.clone()
    }

    async fn ws_connections(&self) -> usize {
        self.state.lock().await.ws_connections
    }

    async fn finish_payloads(&self) -> Vec<Value> {
        self.state.lock().await.finish_payloads.clone()
    }

    async fn sync_payloads(&self) -> Vec<Value> {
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
        let desired = if applied_gen == st.generation {
            None
        } else {
            Some(st.desired.clone())
        };
        let resp = SyncResponse {
            generation: st.generation,
            interval_s: 1,
            update: None,
            desired,
            server_time: None,
            ws: false,
        };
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
        st.desired.tune = None;
        st.generation += 1;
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

struct DaemonProc {
    child: Child,
    log_path: PathBuf,
}

impl DaemonProc {
    fn spawn(
        state_dir: &Path,
        portal_url: &str,
        tesserax: &Path,
        extra_env: &[(&str, &str)],
    ) -> Self {
        fs::write(state_dir.join("token"), format!("{TEST_TOKEN}\n")).expect("write token");
        fs::write(state_dir.join("machine_id"), "m_tunetest\n").expect("write machine_id");

        let log_path = state_dir.join("daemon-test.log");
        let log_file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&log_path)
            .expect("open daemon log");
        let stderr_file = log_file.try_clone().expect("clone daemon log");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kindling"));
        cmd.arg("run")
            .arg("--state-dir")
            .arg(state_dir)
            .env("KINDLING_PORTAL_URL", portal_url)
            .env("KINDLING_TESSERAX", tesserax)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(stderr_file));
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let child = cmd.spawn().expect("spawn kindling daemon");
        Self { child, log_path }
    }

    fn read_logs(&self) -> String {
        fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    fn stop(&mut self) {
        #[cfg(unix)]
        {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(self.child.id() as i32),
                nix::sys::signal::Signal::SIGTERM,
            );
        }
        #[cfg(not(unix))]
        {
            let _ = self.child.kill();
        }
        for _ in 0..200 {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for DaemonProc {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn wait_for<F, Fut>(timeout: Duration, mut pred: F) -> bool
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

fn latest_instance_state(syncs: &[Value], instance_id: &str) -> Option<String> {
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

mod jobs_test;

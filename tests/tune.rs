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
use std::time::{Duration, Instant};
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
        // Clear desired.tune on portal once finish lands (just like real Portal)
        // and bump generation so immediate post-finish sync can pull updated state.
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
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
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
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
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

#[tokio::test]
async fn tune_pickup_streams_ws_events_and_posts_finish() {
    let state_dir = temp_state_dir("pickup");
    let proxy_port = pick_free_port();
    let tune_log = state_dir.join("tune-args.log");

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        tune: Some(sample_tune_job("tr_pickup_01", "qwen-tune", false)),
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();

    let daemon = DaemonProc::spawn(
        &state_dir,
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
    );

    let finished = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected /finish POST; logs:\n{}",
        daemon.read_logs()
    );

    // Wait briefly for final WS frame flush.
    let saw_ws_finished = wait_for(Duration::from_secs(5), || async {
        portal
            .ws_frames()
            .await
            .iter()
            .any(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
    })
    .await;
    assert!(saw_ws_finished, "expected WS finished frame");

    // Verify recipe.toml was written to <state_dir>/tune/<run_id>/recipe.toml.
    assert!(state_dir.join("tune/tr_pickup_01/recipe.toml").is_file());

    // Verify CLI flags passed to `tesserax tune`.
    let args_logged = fs::read_to_string(&tune_log).expect("read tune args log");
    assert!(
        args_logged.contains("--events-jsonl"),
        "args: {args_logged}"
    );
    assert!(args_logged.contains("--output"), "args: {args_logged}");
    assert!(args_logged.contains("journal="), "args: {args_logged}");
    assert!(args_logged.contains("--regime auto"), "args: {args_logged}");
    assert!(
        args_logged.contains("--stages rules,launch,shape"),
        "args: {args_logged}"
    );
    assert!(
        args_logged.contains("--max-trials 10"),
        "args: {args_logged}"
    );
    assert!(
        args_logged.contains("max_seconds=300"),
        "args: {args_logged}"
    );
    assert!(
        args_logged.contains("allow_lossy=false"),
        "args: {args_logged}"
    );

    // Verify WS frames include status, fetch_progress, monotonic seq events, and finished.
    let frames = portal.ws_frames().await;
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("status")
                && f.get("status").and_then(Value::as_str) == Some("fetching")
        }),
        "missing fetching status frame: {frames:?}"
    );
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("fetch_progress")
                && f.get("total").and_then(Value::as_u64) == Some(1024)
        }),
        "missing fetch_progress frame: {frames:?}"
    );

    let event_frames: Vec<&Value> = frames
        .iter()
        .filter(|f| f.get("type").and_then(Value::as_str) == Some("event"))
        .collect();
    let kinds: Vec<&str> = event_frames
        .iter()
        .filter_map(|f| f.get("kind").and_then(Value::as_str))
        .collect();
    for expected in [
        "init",
        "phase",
        "baseline",
        "stage_start",
        "trying",
        "trial",
        "stage_done",
        "done",
    ] {
        assert!(
            kinds.contains(&expected),
            "missing event kind {expected}; got {kinds:?}"
        );
    }
    let seqs: Vec<u64> = event_frames
        .iter()
        .filter_map(|f| f.get("seq").and_then(Value::as_u64))
        .collect();
    for (idx, seq) in seqs.iter().enumerate() {
        assert_eq!(*seq, (idx as u64) + 1, "expected monotonic seqs: {seqs:?}");
    }

    let ws_fin = frames
        .iter()
        .find(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
        .unwrap();
    assert_eq!(
        ws_fin.get("status").and_then(Value::as_str),
        Some("completed")
    );
    assert_eq!(
        ws_fin.get("verdict").and_then(Value::as_str),
        Some("proven")
    );
    assert_eq!(
        ws_fin.get("auto_applied").and_then(Value::as_bool),
        Some(true)
    );

    // Verify /finish payload.
    let finish_list = portal.finish_payloads().await;
    assert_eq!(finish_list.len(), 1);
    let fin = &finish_list[0];
    assert_eq!(fin.get("status").and_then(Value::as_str), Some("completed"));
    assert_eq!(fin.get("verdict").and_then(Value::as_str), Some("proven"));
    assert_eq!(
        fin.get("primary_gain_pct").and_then(Value::as_f64),
        Some(12.5)
    );
    assert_eq!(fin.get("evaluated_trials").and_then(Value::as_u64), Some(2));
    assert_eq!(fin.get("skipped_trials").and_then(Value::as_u64), Some(0));
    assert_eq!(
        fin.get("base_hash").and_then(Value::as_str),
        Some("basehash123")
    );
    assert_eq!(
        fin.get("schema_hash").and_then(Value::as_str),
        Some("schemahash456")
    );
    assert_eq!(fin.get("chip").and_then(Value::as_str), Some("sm_121"));
    assert!(
        fin.get("overlay_toml")
            .and_then(Value::as_str)
            .is_some_and(|s| s.contains("gemm_q4:bm"))
    );
    assert!(fin.get("overlay_json").is_some_and(Value::is_object));
    assert!(fin.get("scorecard").is_some_and(Value::is_array));
    assert!(fin.get("wins").is_some_and(Value::is_array));
    assert!(fin.get("guard_stats").is_some_and(Value::is_object));

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn tune_pause_running_quiesces_and_auto_resumes_instances() {
    let state_dir = temp_state_dir("quiesce");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000001", "serve-model", 1);

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        instances: vec![inst.clone()],
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_DELAY_MS", "350")],
    );

    // Wait for serving instance to come up Running.
    let became_running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000001").as_deref() == Some("running")
    })
    .await;
    assert!(
        became_running,
        "instance did not reach running; logs:\n{}",
        daemon.read_logs()
    );

    // Dispatch tune with pause_running = true while keeping inst in desired.instances.
    portal
        .update_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                ..Default::default()
            },
            instances: vec![inst.clone()],
            tune: Some(sample_tune_job("tr_quiesce_01", "serve-model", true)),
            ..Default::default()
        })
        .await;

    // During tune, the serving instance must be stopped (absent from running instances)
    // and sync should report `tune: { run_id: "tr_quiesce_01", ... }`.
    let saw_paused = wait_for(Duration::from_secs(10), || async {
        let syncs = portal.sync_payloads().await;
        syncs.iter().any(|s| {
            let tune_active = s
                .get("tune")
                .and_then(|t| t.get("run_id"))
                .and_then(Value::as_str)
                == Some("tr_quiesce_01");
            let inst_running = s
                .get("instances")
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter().any(|i| {
                        i.get("instance_id").and_then(Value::as_str) == Some("inst00000001")
                            && i.get("state").and_then(Value::as_str) == Some("running")
                    })
                });
            tune_active && !inst_running
        })
    })
    .await;
    assert!(
        saw_paused,
        "expected serving instance to be paused while tune ran; logs:\n{}",
        daemon.read_logs()
    );

    // Wait for tune to finish.
    let finished = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected tune /finish; logs:\n{}",
        daemon.read_logs()
    );

    // After tune finishes, the paused instance must automatically resume to `running`!
    let resumed = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000001").as_deref() == Some("running")
            && syncs.last().and_then(|s| s.get("tune")).is_none()
    })
    .await;
    assert!(
        resumed,
        "expected instance to auto-resume after tune finished; logs:\n{}",
        daemon.read_logs()
    );

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn tune_pause_running_false_keeps_instances_running() {
    let state_dir = temp_state_dir("no-quiesce");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000002", "keep-alive-model", 1);

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        instances: vec![inst.clone()],
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_DELAY_MS", "300")],
    );

    let became_running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000002").as_deref() == Some("running")
    })
    .await;
    assert!(became_running, "instance did not start");

    let sync_before_tune = portal.sync_payloads().await.len();
    portal
        .update_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                ..Default::default()
            },
            instances: vec![inst],
            tune: Some(sample_tune_job("tr_no_pause_01", "keep-alive-model", false)),
            ..Default::default()
        })
        .await;

    let finished = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "tune did not finish; logs:\n{}",
        daemon.read_logs()
    );

    // Every sync payload after the tune was dispatched must still show inst00000002 running.
    let syncs = portal.sync_payloads().await;
    let after_dispatch = &syncs[sync_before_tune..];
    assert!(
        after_dispatch.iter().all(|s| {
            s.get("instances")
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter().any(|i| {
                        i.get("instance_id").and_then(Value::as_str) == Some("inst00000002")
                            && i.get("state").and_then(Value::as_str) == Some("running")
                    })
                })
        }),
        "expected instance to remain running with pause_running=false"
    );

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn tune_remote_ws_cancel_stops_tesserax_and_resumes_paused_instance() {
    let state_dir = temp_state_dir("cancel");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000003", "cancel-model", 1);

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        instances: vec![inst.clone()],
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_MODE", "slow"), ("FAKE_TUNE_DELAY_MS", "50")],
    );

    let became_running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000003").as_deref() == Some("running")
    })
    .await;
    assert!(became_running, "instance did not start");

    portal
        .update_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                ..Default::default()
            },
            instances: vec![inst],
            tune: Some(sample_tune_job("tr_cancel_01", "cancel-model", true)),
            ..Default::default()
        })
        .await;

    // Wait until WS has streamed a `trying` event from the slow tune run.
    let saw_trying = wait_for(Duration::from_secs(15), || async {
        portal.ws_frames().await.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("event")
                && f.get("kind").and_then(Value::as_str) == Some("trying")
        })
    })
    .await;
    assert!(
        saw_trying,
        "expected trying event over WS; logs:\n{}",
        daemon.read_logs()
    );

    // Send remote cancel over WS!
    assert!(portal.send_ws_cancel().await, "failed to send WS cancel");

    // Verify /finish reports status="cancelled" with no overlay_toml.
    let finished = wait_for(Duration::from_secs(10), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected /finish after cancel; logs:\n{}",
        daemon.read_logs()
    );

    let fin = &portal.finish_payloads().await[0];
    assert_eq!(fin.get("status").and_then(Value::as_str), Some("cancelled"));
    assert!(fin.get("overlay_toml").is_none());

    // Verify `cancelled` event and terminal `finished` frame arrived on WS. The daemon posts
    // /finish before it sends the terminal frame, so wait for the frame.
    wait_for(Duration::from_secs(10), || async {
        portal
            .ws_frames()
            .await
            .iter()
            .any(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
    })
    .await;
    let frames = portal.ws_frames().await;
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("event")
                && f.get("kind").and_then(Value::as_str) == Some("cancelled")
        }),
        "expected cancelled event frame on WS: {frames:?}"
    );
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("finished")
                && f.get("status").and_then(Value::as_str) == Some("cancelled")
        }),
        "expected finished(cancelled) frame on WS: {frames:?}"
    );

    // Paused instance must resume automatically after cancel!
    let resumed = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000003").as_deref() == Some("running")
    })
    .await;
    assert!(resumed, "expected paused instance to resume after cancel");

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn tune_ws_reconnects_mid_run_and_finish_retries_transient_500() {
    let state_dir = temp_state_dir("rr");
    let proxy_port = pick_free_port();

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        tune: Some(sample_tune_job("tr_retry_01", "retry-model", false)),
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    {
        let mut st = portal.state.lock().await;
        st.drop_first_ws_after_init = true;
        st.finish_fail_first_n = 2;
    }

    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_DELAY_MS", "350")],
    );

    // Must survive the mid-run WS disconnect, reconnect, retry /finish twice, and succeed.
    let finished = wait_for(Duration::from_secs(20), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected /finish to succeed after retries; logs:\n{}",
        daemon.read_logs()
    );

    let saw_ws_finished = wait_for(Duration::from_secs(5), || async {
        portal
            .ws_frames()
            .await
            .iter()
            .any(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
    })
    .await;
    assert!(
        saw_ws_finished,
        "expected WS finished frame after reconnect"
    );
    assert!(
        portal.ws_connections().await >= 2,
        "expected WS to reconnect after first connection dropped"
    );

    let fin = &portal.finish_payloads().await[0];
    assert_eq!(fin.get("status").and_then(Value::as_str), Some("completed"));
    assert_eq!(fin.get("verdict").and_then(Value::as_str), Some("proven"));

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

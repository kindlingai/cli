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
use kindling_testkit::{DaemonProc, PortalSync, fake_tesserax_bin, pick_free_port, temp_state_dir};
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

const TEST_TOKEN: &str = "kdm_tune_test_token";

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
    sync: PortalSync,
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
        let (url, shutdown_tx) = kindling_testkit::serve_portal(
            "bind mock tune portal",
            true,
            &state,
            handle_mock_portal,
        )
        .await;
        Self {
            url,
            state,
            shutdown_tx,
        }
    }

    async fn update_desired(&self, desired: DesiredState) {
        self.state.lock().await.sync.update(desired);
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

fn launch_daemon(
    state_dir: &Path,
    portal_url: &str,
    tesserax: &Path,
    extra_env: &[(&str, &str)],
) -> DaemonProc {
    fs::write(state_dir.join("token"), format!("{TEST_TOKEN}\n")).expect("write token");
    fs::write(state_dir.join("machine_id"), "m_tunetest\n").expect("write machine_id");

    kindling_testkit::spawn_daemon(
        env!("CARGO_BIN_EXE_kindling"),
        state_dir,
        portal_url,
        tesserax,
        extra_env,
        #[cfg(not(unix))]
        true,
    )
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

fn tune_state(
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

async fn start_serving(
    dir: &Path,
    port: u16,
    inst: &DesiredInstance,
    env: &[(&str, &str)],
) -> (MockTunePortal, DaemonProc) {
    let portal = MockTunePortal::start(tune_state(port, vec![inst.clone()], None)).await;
    let daemon = launch_daemon(dir, &portal.url, &fake_tesserax_bin(), env);
    let running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, &inst.instance_id).as_deref() == Some("running")
    })
    .await;
    assert!(
        running,
        "{} did not reach running\n{}",
        inst.instance_id,
        daemon.read_logs()
    );
    (portal, daemon)
}

async fn wait_finish(portal: &MockTunePortal, daemon: &DaemonProc, seconds: u64) {
    let finished = wait_for(Duration::from_secs(seconds), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(finished, "expected /finish\n{}", daemon.read_logs());
}

fn start_pickup(state_dir: &Path, portal: &MockTunePortal, tune_log: &Path) -> DaemonProc {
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

async fn wait_terminal(portal: &MockTunePortal) {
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
}

fn check_tune_args(tune_log: &Path) {
    // Verify CLI flags passed to `tesserax tune`.
    let args_logged = fs::read_to_string(tune_log).expect("read tune args log");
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
}

async fn check_frames(portal: &MockTunePortal) {
    // WS frames: status, fetch_progress, monotonic seq events, finished.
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
}

async fn check_report(portal: &MockTunePortal) {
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
}

async fn wait_paused(portal: &MockTunePortal, daemon: &DaemonProc) {
    // Tune stops the serving instance and sync reports `tune`.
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
}

async fn wait_resumed(portal: &MockTunePortal, daemon: &DaemonProc) {
    // The paused instance must resume to `running` after tune.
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
}

async fn check_uninterrupted(portal: &MockTunePortal, sync_before_tune: usize) {
    // Post-dispatch syncs must still show inst00000002 running.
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
}

async fn wait_trying(portal: &MockTunePortal, daemon: &DaemonProc) {
    // Wait for the slow tune's `trying` WS event.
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
}

async fn check_cancelled(portal: &MockTunePortal) {
    // /finish posts before the terminal frame, so await frame.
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
}

async fn wait_restart(portal: &MockTunePortal) {
    // Paused instance must resume automatically after cancel!
    let resumed = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000003").as_deref() == Some("running")
    })
    .await;
    assert!(resumed, "expected paused instance to resume after cancel");
}

async fn start_retry(state_dir: &Path, portal: &MockTunePortal) -> DaemonProc {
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

mod jobs_test;

async fn dispatch_tune(
    portal: &MockTunePortal,
    port: u16,
    instance: DesiredInstance,
    job: DesiredTuneJob,
) {
    portal
        .update_desired(tune_state(port, vec![instance], Some(job)))
        .await;
}

async fn tune_portal(port: u16, job: DesiredTuneJob) -> MockTunePortal {
    MockTunePortal::start(tune_state(port, vec![], Some(job))).await
}

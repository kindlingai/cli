use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::machine::{gb_to_bytes, parse_machine_json};
use kindling::metrics::{
    MAX_UNSENT_BUCKETS_PER_INSTANCE, MetricsStore, bucket_start_for, hist_index,
    parse_prometheus_tokens,
};
use kindling::proto::{
    DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs, SyncResponse,
};
use kindling::recipe::validate_recipe;
use reqwest::Client;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("kindling-test-{prefix}-{}-{n}", std::process::id()));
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

static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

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
            panic!("fake_tesserax executable not found in cargo JSON output");
        })
        .clone()
}

#[derive(Clone)]
struct FakePortalState {
    generation: u64,
    interval_s: u64,
    desired: DesiredState,
    revoked: bool,
    sync_payloads: Vec<String>,
}

struct FakePortal {
    url: String,
    state: Arc<Mutex<FakePortalState>>,
    shutdown_tx: watch::Sender<bool>,
}

impl FakePortal {
    async fn start(initial_desired: DesiredState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake portal");
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(FakePortalState {
            generation: 1,
            interval_s: 1,
            desired: initial_desired,
            revoked: false,
            sync_payloads: Vec::new(),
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
                                async move { Ok::<_, Infallible>(handle_portal_req(s, req).await) }
                            });
                            let _ = auto::Builder::new(TokioExecutor::new())
                                .serve_connection(io, svc)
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

    async fn set_revoked(&self, revoked: bool) {
        let mut st = self.state.lock().await;
        st.revoked = revoked;
    }

    async fn sync_count(&self) -> usize {
        self.state.lock().await.sync_payloads.len()
    }

    async fn sync_payloads(&self) -> Vec<String> {
        self.state.lock().await.sync_payloads.clone()
    }

    fn stop(&self) {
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

        let desired = if applied_gen == st.generation {
            None
        } else {
            Some(st.desired.clone())
        };

        let resp = SyncResponse {
            generation: st.generation,
            interval_s: st.interval_s,
            update: None,
            desired,
            server_time: None,
            ws: false,
        };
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

struct DaemonProc {
    child: Child,
    log_path: PathBuf,
}

impl DaemonProc {
    fn spawn(state_dir: &Path, portal_url: &str, tesserax: &Path) -> Self {
        let log_path = state_dir.join("daemon-test.log");
        let log_file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&log_path)
            .expect("open daemon log");
        let stderr_file = log_file.try_clone().expect("clone daemon log");

        let child = Command::new(env!("CARGO_BIN_EXE_kindling"))
            .arg("run")
            .arg("--state-dir")
            .arg(state_dir)
            .env("KINDLING_PORTAL_URL", portal_url)
            .env("KINDLING_TESSERAX", tesserax)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .expect("spawn kindling daemon");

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

fn sample_recipe(name: &str) -> String {
    format!(
        r#"name = "{name}"
about = "Test recipe for {name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
max_model_len = 8192
slots = 2
"#
    )
}

fn sample_instance(id: &str, name: &str, start_seq: u64) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq,
        catalog_id: name.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: sample_recipe(name),
        budget_bytes: 2 * (1u64 << 30),
        disk_bytes: 1024 * 1024,
        min_tesserax: Some("0.4.21".to_string()),
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(2),
            served_model_name: Some(name.to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

async fn wait_for_models(client: &Client, proxy_port: u16, expected_models: &[&str]) {
    let url = format!("http://127.0.0.1:{proxy_port}/v1/models");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(resp) = client.get(&url).send().await
                && resp.status().is_success()
                && let Ok(val) = resp.json::<Value>().await
                && let Some(arr) = val.get("data").and_then(|d| d.as_array())
            {
                let ids: Vec<&str> = arr
                    .iter()
                    .filter_map(|m| m.get("id").and_then(|v| v.as_str()))
                    .collect();
                if expected_models.iter().all(|m| ids.contains(m)) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for models {expected_models:?} on port {proxy_port}")
    });
}

mod integration_test;

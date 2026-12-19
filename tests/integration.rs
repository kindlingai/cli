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
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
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
    panic!("timed out waiting for models {expected_models:?} on port {proxy_port}");
}

#[test]
fn recipe_vectors_ok_and_bad() {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/recipe_vectors");

    let mut ok_count = 0;
    for entry in fs::read_dir(base.join("ok")).expect("read ok vectors") {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        let text = fs::read_to_string(&path).unwrap();
        let res = validate_recipe(&text);
        assert!(
            res.is_ok(),
            "expected OK vector {} to pass, got {:?}",
            path.display(),
            res.err()
        );
        ok_count += 1;
    }
    assert_eq!(
        ok_count, 26,
        "expected 10 single-node public recipes + 5 built-ins + 1 weight-streaming + 1 cluster + 1 bounded-kv + 1 live + 7 Tessera value-rule = 26 ok vectors"
    );

    let mut bad_count = 0;
    let mut bad_names = std::collections::BTreeSet::new();
    for entry in fs::read_dir(base.join("bad")).expect("read bad vectors") {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        bad_names.insert(path.file_name().unwrap().to_string_lossy().into_owned());
        let text = fs::read_to_string(&path).unwrap();
        let res = validate_recipe(&text);
        assert!(
            res.is_err(),
            "expected BAD vector {} to fail, but it passed",
            path.display()
        );
        bad_count += 1;
    }
    assert!(
        bad_count >= 44,
        "expected at least 44 bad recipe vectors, got {bad_count}"
    );

    // managed.txt names bad vectors that only managed readers reject; each must exist.
    let managed = fs::read_to_string(base.join("managed.txt")).expect("read managed.txt");
    let managed: Vec<&str> = managed
        .lines()
        .map(|l| l.split('#').next().unwrap().trim())
        .filter(|l| !l.is_empty())
        .collect();
    assert!(!managed.is_empty());
    for name in &managed {
        assert!(
            bad_names.contains(*name),
            "managed.txt lists {name}, which is not a bad vector"
        );
    }

    // Verify profile repos are collected into ValidatedRecipe.repos and strict edge cases fail.
    let profile_repos = validate_recipe(
        r#"
name = "multi-repo-profile"
default_profile = "alt"

[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"

[profile.alt]
about = "Alt profile with M2/M3/M4 slash"
unset = ["kv_store"]

[profile.alt.weights]
hf = "kindlingai/alt@fedcba9876543210fedcba9876543210fedcba98"
extra = { draft = "kindlingai/draft@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }

[profile.alt.serve]
no_host_embed = true
vision_path = "none"
kv_store = "none"
"#,
    )
    .expect("valid multi-repo profile recipe");
    assert_eq!(
        profile_repos.repos,
        vec![
            "kindlingai/alt".to_string(),
            "kindlingai/base".to_string(),
            "kindlingai/draft".to_string(),
        ]
    );

    assert!(
        validate_recipe(
            r#"
name = "bad-no-host-embed-type"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
no_host_embed = "true"
"#
        )
        .is_err()
    );

    validate_recipe(
        r#"
name = "good-weight-streaming"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
allow_weight_streaming = true
[profile.off]
unset = ["allow_weight_streaming"]
[profile.off.serve]
allow_weight_streaming = false
"#,
    )
    .expect("boolean allow_weight_streaming must pass");

    assert!(
        validate_recipe(
            r#"
name = "bad-weight-streaming-string"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
allow_weight_streaming = "yes"
"#
        )
        .is_err()
    );

    assert!(
        validate_recipe(
            r#"
name = "bad-weight-streaming-int"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
allow_weight_streaming = 1
"#
        )
        .is_err()
    );

    assert!(
        validate_recipe(
            r#"
name = "bad-profile-names"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[profile.x]
names = "rules.toml"
"#
        )
        .is_err()
    );

    assert!(
        validate_recipe(
            r#"
name = "bad-profile-unset-disallowed"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[profile.x]
unset = ["api_key"]
"#
        )
        .is_err()
    );

    let check = |file: &str| {
        Command::new(env!("CARGO_BIN_EXE_kindling"))
            .args(["recipes", "check"])
            .arg(base.join(file))
            .status()
            .expect("run kindling recipes check")
    };
    assert!(check("ok/builtin-flux2-klein.toml").success());
    assert_eq!(check("bad/serve-vad.toml").code(), Some(1));
}

#[test]
fn machine_json_nullable_device_free_and_unsupported() {
    let json = r#"{"os":"linux","arch":"aarch64","device":"NVIDIA GB10","backend":"cuda","device_arch":"sm_121","driver":"580.95","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":null,"host_memory_gb":128.0,"host_available_gb":96.5}"#;
    let probe = parse_machine_json(json, "spark-1".to_string()).expect("parse machine json");
    assert!(probe.supported);
    assert_eq!(probe.device_free_bytes, None);
    assert_eq!(probe.inventory.device_memory_bytes, gb_to_bytes(128.0));
    assert_eq!(probe.host_available_bytes, gb_to_bytes(96.5));

    let cpu_json = r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"cpu","device_arch":"","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#;
    let cpu_probe = parse_machine_json(cpu_json, "cpu-box".to_string()).expect("parse cpu json");
    assert!(!cpu_probe.supported);

    // Canonical Tessera CPU (`host`) backend is supported for serving, not GPU Campfire encoding.
    let host_json = r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#;
    let host_probe =
        parse_machine_json(host_json, "host-box".to_string()).expect("parse host json");
    assert!(host_probe.supported);
    assert!(host_probe.inventory.shares_host_memory);
    assert_eq!(host_probe.inventory.device_memory_bytes, gb_to_bytes(32.0));
    assert_eq!(host_probe.device_free_bytes, Some(gb_to_bytes(16.0)));
    assert!(kindling::machine::is_supported_backend("host"));
    assert!(!kindling::machine::is_supported_gpu_backend("host"));

    // Legacy/partial host JSON (device_memory_gb=0, device_free_gb=null) normalizes to host RAM.
    let host_legacy_json = r#"{"os":"linux","arch":"aarch64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":false,"device_memory_gb":0.0,"device_free_gb":null,"host_memory_gb":64.0,"host_available_gb":40.0}"#;
    let host_legacy =
        parse_machine_json(host_legacy_json, "arm-box".to_string()).expect("parse host legacy");
    assert!(host_legacy.supported);
    assert!(host_legacy.inventory.shares_host_memory);
    assert_eq!(host_legacy.inventory.device_memory_bytes, gb_to_bytes(64.0));
    assert_eq!(host_legacy.device_free_bytes, Some(gb_to_bytes(40.0)));

    // Exercise OnceLock JSON discovery and `fake_tesserax machine`.
    let bin = fake_tesserax_bin();
    assert!(
        bin.is_file(),
        "fake_tesserax binary must exist at {}",
        bin.display()
    );
    let out = Command::new(&bin)
        .arg("machine")
        .output()
        .expect("run fake_tesserax machine");
    assert!(out.status.success());
    let parsed = parse_machine_json(&String::from_utf8_lossy(&out.stdout), "fake-host".into())
        .expect("parse fake_tesserax machine output");
    assert!(parsed.supported);
}

#[tokio::test]
async fn metrics_buckets_histograms_and_cap() {
    assert_eq!(hist_index(0), 0);
    assert_eq!(hist_index(25), 0);
    assert_eq!(hist_index(26), 1);
    assert_eq!(hist_index(300_000), 11);
    assert_eq!(hist_index(300_001), 12);
    assert_eq!(bucket_start_for(1_796_810_555), 1_796_810_400);

    let prom = "# HELP tessera:prompt_tokens_total Prompt tokens\n\
                tessera:prompt_tokens_total 42\n\
                tessera:generation_tokens_total{model=\"x\"} 108\n";
    assert_eq!(parse_prometheus_tokens(prom), (42, 108, None));

    let store = MetricsStore::new();
    let base_s: u64 = 1_700_000_100; // multiple of 300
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

    let pending = store.pending_buckets().await;
    assert_eq!(pending.len(), MAX_UNSENT_BUCKETS_PER_INSTANCE);
    assert_eq!(pending[0].start, base_s + 10 * 300);
    assert_eq!(pending[0].busy_ms, 120);
    assert_eq!(pending[0].by_key.get("key_1a2b3c4d"), Some(&1));

    let ack_keys: Vec<(String, u64)> = pending
        .iter()
        .map(|b| (b.instance_id.clone(), b.start))
        .collect();
    store.ack_buckets(&ack_keys).await;
    assert!(store.pending_buckets().await.is_empty());
}

#[tokio::test]
async fn proxy_sse_dual_routing_single_default_404_and_auth_stripping() {
    let state_dir = temp_state_dir("proxy");
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();

    // Seed machine token so daemon starts directly in sync mode.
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
        instances: vec![sample_instance("aaaa1111bbbb", "alpha", 1)],
        remove_weights: vec![],
        ..Default::default()
    };

    let portal = FakePortal::start(initial.clone()).await;
    let mut daemon = DaemonProc::spawn(&state_dir, &portal.url, &tesserax);
    let client = Client::builder().no_proxy().build().unwrap();

    wait_for_models(&client, proxy_port, &["alpha"]).await;

    // 1. Single instance used WITHOUT a `model` field; client Authorization and x-api-key stripped;
    //    SSE chunks arrive incrementally.
    let mut resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .header(AUTHORIZATION, "Bearer client-secret-must-be-stripped")
        .header("x-api-key", "client-x-api-key-must-be-stripped")
        .json(&json!({"messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .expect("single-instance chat request");

    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );
    assert_eq!(
        resp.headers()
            .get("x-saw-x-api-key")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
    assert_eq!(
        resp.headers()
            .get("x-auth-internal")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    let mut chunk_times = Vec::new();
    let mut full_text = String::new();
    while let Some(bytes) = resp.chunk().await.expect("sse chunk") {
        if !bytes.is_empty() {
            chunk_times.push(Instant::now());
            full_text.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    assert!(full_text.contains("\"chunk\":1"));
    assert!(full_text.contains("\"chunk\":3"));
    assert!(full_text.contains("[DONE]"));
    assert!(
        chunk_times.len() >= 2,
        "expected incremental SSE chunks, got {} frames",
        chunk_times.len()
    );
    let spread = chunk_times
        .last()
        .unwrap()
        .duration_since(*chunk_times.first().unwrap());
    assert!(
        spread >= Duration::from_millis(50),
        "expected SSE chunks to stream incrementally (spread {:?})",
        spread
    );

    // 2. Unknown path -> 404, /v1/realtime -> 501, /health -> 200, /kindling/status -> 200.
    let not_found = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/nonexistent"))
        .send()
        .await
        .unwrap();
    assert_eq!(not_found.status().as_u16(), 404);

    let realtime = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/realtime"))
        .send()
        .await
        .unwrap();
    assert_eq!(realtime.status().as_u16(), 501);

    let health: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    let status: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/kindling/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["linked"], true);

    // 3. Add a second LLM instance (`beta`) and verify JSON `model` routing + 404 on unknown model.
    let mut dual = initial;
    dual.instances
        .push(sample_instance("cccc2222dddd", "beta", 1));
    portal.update_desired(dual).await;
    wait_for_models(&client, proxy_port, &["alpha", "beta"]).await;

    let r_alpha = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "alpha", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_alpha.status().as_u16(), 200);
    assert_eq!(
        r_alpha
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );

    let r_beta = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "beta", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_beta.status().as_u16(), 200);
    assert_eq!(
        r_beta
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("beta")
    );

    let r_missing = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "does-not-exist", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_missing.status().as_u16(), 404);
    let missing_body: Value = r_missing.json().await.unwrap();
    assert_eq!(missing_body["error"], "model not found");

    // 3b. Query string `?model=beta` and multipart/form-data routing.
    let r_query = client
        .post(format!(
            "http://127.0.0.1:{proxy_port}/v1/chat/completions?model=beta"
        ))
        .json(&json!({"messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_query.status().as_u16(), 200);
    assert_eq!(
        r_query
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("beta")
    );

    let boundary = "----KindlingTestBoundary";
    let mp_body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nalpha\r\n--{boundary}--\r\n"
    );
    let r_mp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_mp.status().as_u16(), 200);
    assert_eq!(
        r_mp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );

    // 4. Verify `/v1/models/{id}` lookup.
    let card_resp = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/models/beta"))
        .send()
        .await
        .unwrap();
    assert_eq!(card_resp.status().as_u16(), 200);
    let card_json: Value = card_resp.json().await.unwrap();
    assert_eq!(card_json["id"], "beta");

    daemon.stop();
    portal.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn privacy_canary_never_in_sync_payload_or_daemon_logs() {
    let state_dir = temp_state_dir("privacy");
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();
    fs::write(state_dir.join("token"), "kdm_test_token\n").unwrap();

    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * (1u64 << 30),
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![sample_instance("aaaa3333bbbb", "canary-model", 1)],
        remove_weights: vec![],
        ..Default::default()
    };

    let portal = FakePortal::start(desired).await;
    let mut daemon = DaemonProc::spawn(&state_dir, &portal.url, &tesserax);
    let client = Client::builder().no_proxy().build().unwrap();

    wait_for_models(&client, proxy_port, &["canary-model"]).await;

    let sync_before = portal.sync_count().await;

    let resp = client
        .post(format!(
            "http://127.0.0.1:{proxy_port}/v1/chat/completions?debug=CANARY-7f3a"
        ))
        .json(&json!({
            "model": "canary-model",
            "messages": [{"role": "user", "content": "secret payload CANARY-7f3a"}]
        }))
        .send()
        .await
        .expect("send canary request");
    assert_eq!(resp.status().as_u16(), 200);
    let _ = resp.text().await;

    // Wait for at least one sync after the canary request.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && portal.sync_count().await <= sync_before {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(portal.sync_count().await > sync_before);

    let payloads = portal.sync_payloads().await;
    for p in &payloads {
        assert!(
            !p.contains("CANARY-7f3a"),
            "privacy violation: sync payload contained canary!"
        );
    }

    let logs = daemon.read_logs();
    assert!(
        !logs.contains("CANARY-7f3a"),
        "privacy violation: daemon log output contained canary!"
    );

    daemon.stop();
    portal.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn offline_restart_recovers_instance_from_desired_json() {
    let state_dir = temp_state_dir("offline");
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();
    fs::write(state_dir.join("token"), "kdm_test_token\n").unwrap();

    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * (1u64 << 30),
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![sample_instance("aaaa4444bbbb", "offline-model", 1)],
        remove_weights: vec![],
        ..Default::default()
    };

    let portal = FakePortal::start(desired).await;
    portal.state.lock().await.interval_s = 60;
    let portal_url = portal.url.clone();
    let mut daemon = DaemonProc::spawn(&state_dir, &portal_url, &tesserax);
    let client = Client::builder().no_proxy().build().unwrap();

    wait_for_models(&client, proxy_port, &["offline-model"]).await;
    assert!(state_dir.join("desired.json").exists());

    // The portal must see readiness before the next heartbeat, even without a WebSocket.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if portal.sync_payloads().await.iter().any(|body| {
                let request: Value = serde_json::from_str(body).unwrap();
                request["instances"][0]["state"] == "running"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("ready status did not wake sync");

    // Stop daemon and kill the fake portal completely.
    daemon.stop();
    portal.stop();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Restart daemon while portal is unreachable.
    let mut daemon2 = DaemonProc::spawn(&state_dir, &portal_url, &tesserax);
    wait_for_models(&client, proxy_port, &["offline-model"]).await;

    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "offline-model", "messages": []}))
        .send()
        .await
        .expect("offline inference request");
    assert_eq!(resp.status().as_u16(), 200);

    daemon2.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn revocation_stops_child_and_wipes_token_and_desired() {
    let state_dir = temp_state_dir("revoke");
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();
    fs::write(state_dir.join("token"), "kdm_test_token\n").unwrap();

    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * (1u64 << 30),
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![sample_instance("aaaa5555bbbb", "revoke-model", 1)],
        remove_weights: vec![],
        ..Default::default()
    };

    let portal = FakePortal::start(desired).await;
    let mut daemon = DaemonProc::spawn(&state_dir, &portal.url, &tesserax);
    let client = Client::builder().no_proxy().build().unwrap();

    wait_for_models(&client, proxy_port, &["revoke-model"]).await;

    let child_port: u16 = fs::read_to_string(state_dir.join("instances/aaaa5555bbbb/port"))
        .expect("read child port")
        .trim()
        .parse()
        .unwrap();

    // Revoke machine on portal.
    portal.set_revoked(true).await;

    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if !state_dir.join("token").exists() && !state_dir.join("desired.json").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(
        !state_dir.join("token").exists(),
        "token file must be deleted on revocation"
    );
    assert!(
        !state_dir.join("desired.json").exists(),
        "desired.json must be deleted on revocation"
    );

    // Child process must no longer be listening.
    let child_alive = client
        .get(format!("http://127.0.0.1:{child_port}/health"))
        .send()
        .await
        .is_ok();
    assert!(
        !child_alive,
        "child tesserax process must be terminated on revocation"
    );

    // Proxy /v1/models should now be empty.
    let models: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(models["data"].as_array().unwrap().len(), 0);

    daemon.stop();
    portal.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

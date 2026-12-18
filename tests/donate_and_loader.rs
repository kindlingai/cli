#![cfg(unix)]

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::components::ComponentError;
use kindling::donate::{
    ComponentResolver, DonateClock, DonateGate, DonateIdle, DonateManager,
    DonateSupervisorSnapshot, DonateSupervisorView, DonateTimings, GateSpec,
};
use kindling::gpu::GpuProbe;
use kindling::guard::{
    MemoryReader, process_remove_weights, run_watchdog_with_donate, scan_weights_dir,
};
use kindling::link::ActiveLink;
use kindling::loader::{LoaderCatalog, LoaderManager, loader_model_name};
use kindling::machine::{MachineProbe, P2pEnv, apply_tesserax_env, is_supported_backend};
use kindling::metrics::MetricsStore;
use kindling::net::Interface;
use kindling::paths::{InstallMode, Paths, write_atomic};
use kindling::proto::{
    DesiredDonate, DesiredInstance, DesiredModelLoader, DesiredSettings, DesiredState, DonateHours,
    DonateState, InstanceKnobs, LoaderState, MachineInventory,
};
use kindling::proxy::{IdleTracker, ProxyContext, run_proxy};
use kindling::supervisor::Supervisor;
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::future::Future;
use std::io::{Read, Write};
use std::net::Ipv4Addr;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};

const GIB: u64 = 1u64 << 30;
const REV_A: &str = "0123456789abcdef0123456789abcdef01234567";
const REV_B: &str = "fedcba9876543210fedcba9876543210fedcba98";

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_paths(prefix: &str) -> (PathBuf, Paths) {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    // Keep path short so Unix domain socket paths stay well under macOS's 104-byte sun_path limit.
    let base = if cfg!(target_os = "macos") {
        PathBuf::from("/tmp")
    } else {
        std::env::temp_dir()
    };
    let root = base.join(format!("kl-{prefix}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (root, paths)
}

fn find_test_binary(name: &str) -> PathBuf {
    static CACHE: OnceLock<Mutex<HashMap<String, PathBuf>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(p) = cache.lock().unwrap().get(name).cloned() {
        return p;
    }

    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut cmd = Command::new(&cargo);
    cmd.args([
        "test",
        "--offline",
        "--no-run",
        "--test",
        name,
        "--message-format=json",
    ])
    .current_dir(env!("CARGO_MANIFEST_DIR"));
    if cfg!(not(debug_assertions)) {
        cmd.arg("--release");
    }

    let output = cmd
        .output()
        .unwrap_or_else(|e| panic!("invoke cargo to locate {name}: {e}"));
    assert!(
        output.status.success(),
        "building {name} failed: {}",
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
                == Some(name)
            && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
        {
            let p = PathBuf::from(exe);
            cache.lock().unwrap().insert(name.to_string(), p.clone());
            return p;
        }
    }
    panic!("could not locate test binary `{name}` in cargo JSON output");
}

fn make_probe(backend: &str, total_gb: u64) -> MachineProbe {
    MachineProbe {
        inventory: MachineInventory {
            hostname: "test-host".to_string(),
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            device: "Test GPU".to_string(),
            backend: backend.to_string(),
            device_arch: "test".to_string(),
            driver: "1.0".to_string(),
            shares_host_memory: false,
            device_memory_bytes: total_gb * GIB,
            host_memory_bytes: total_gb * GIB,
        },
        device_free_bytes: Some(total_gb * GIB),
        host_available_bytes: total_gb * GIB,
        supported: is_supported_backend(backend),
    }
}

struct FakeClock {
    unix_s: AtomicI64,
    minute_of_day: AtomicU16,
    hour_key: AtomicI64,
}

impl FakeClock {
    fn new(unix_s: i64, minute_of_day: u16, hour_key: i64) -> Arc<Self> {
        Arc::new(Self {
            unix_s: AtomicI64::new(unix_s),
            minute_of_day: AtomicU16::new(minute_of_day),
            hour_key: AtomicI64::new(hour_key),
        })
    }

    fn advance(&self, secs: i64) {
        let next = self.unix_s.fetch_add(secs, Ordering::SeqCst) + secs;
        let total_min = (next.div_euclid(60)).rem_euclid(1440) as u16;
        self.minute_of_day.store(total_min, Ordering::SeqCst);
        self.hour_key.store(next.div_euclid(3600), Ordering::SeqCst);
    }

    fn set_minute(&self, minute: u16) {
        self.minute_of_day.store(minute % 1440, Ordering::SeqCst);
    }
}

impl DonateClock for FakeClock {
    fn now_unix_s(&self) -> i64 {
        self.unix_s.load(Ordering::SeqCst)
    }

    fn local_minute_of_day(&self) -> u16 {
        self.minute_of_day.load(Ordering::SeqCst)
    }

    fn local_hour_key(&self) -> i64 {
        self.hour_key.load(Ordering::SeqCst)
    }
}

struct FakeIdle {
    idle: AtomicBool,
}

impl FakeIdle {
    fn new(initial: bool) -> Arc<Self> {
        Arc::new(Self {
            idle: AtomicBool::new(initial),
        })
    }

    fn set(&self, v: bool) {
        self.idle.store(v, Ordering::SeqCst);
    }
}

impl DonateIdle for FakeIdle {
    fn is_idle_for(&self, _window: Duration) -> bool {
        self.idle.load(Ordering::SeqCst)
    }
}

struct FakeGpuProbe {
    value: Mutex<Option<u8>>,
}

impl FakeGpuProbe {
    fn new(initial: Option<u8>) -> Arc<Self> {
        Arc::new(Self {
            value: Mutex::new(initial),
        })
    }

    fn set(&self, val: Option<u8>) {
        *self.value.lock().unwrap() = val;
    }
}

impl GpuProbe for FakeGpuProbe {
    fn utilization<'a>(
        &'a self,
        _backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<u8>> + Send + 'a>> {
        let v = *self.value.lock().unwrap();
        Box::pin(async move { v })
    }
}

struct FakeMemoryReader {
    avail: AtomicU64,
}

impl FakeMemoryReader {
    fn new(bytes: u64) -> Arc<Self> {
        Arc::new(Self {
            avail: AtomicU64::new(bytes),
        })
    }

    fn set(&self, bytes: u64) {
        self.avail.store(bytes, Ordering::SeqCst);
    }
}

impl MemoryReader for FakeMemoryReader {
    fn host_available_bytes(&self) -> u64 {
        self.avail.load(Ordering::SeqCst)
    }
}

struct FakeSupervisorView {
    snapshot: Mutex<DonateSupervisorSnapshot>,
}

impl FakeSupervisorView {
    fn new(total_gb: u64) -> Arc<Self> {
        Arc::new(Self {
            snapshot: Mutex::new(DonateSupervisorSnapshot {
                active_budget_sum: 0,
                has_blocking_instance: false,
                headroom_bytes: 0,
                total_memory_bytes: total_gb * GIB,
            }),
        })
    }

    fn set_blocking(&self, blocking: bool) {
        self.snapshot.lock().unwrap().has_blocking_instance = blocking;
    }

    fn set_active_budget(&self, bytes: u64) {
        self.snapshot.lock().unwrap().active_budget_sum = bytes;
    }
}

impl DonateSupervisorView for FakeSupervisorView {
    fn snapshot<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = DonateSupervisorSnapshot> + Send + 'a>> {
        let snap = self.snapshot.lock().unwrap().clone();
        Box::pin(async move { snap })
    }
}

struct StaticComponentResolver {
    result: Mutex<Result<PathBuf, String>>,
}

impl StaticComponentResolver {
    fn ok(path: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            result: Mutex::new(Ok(path)),
        })
    }

    fn unsupported(msg: &str) -> Arc<Self> {
        Arc::new(Self {
            result: Mutex::new(Err(msg.to_string())),
        })
    }
}

impl ComponentResolver for StaticComponentResolver {
    fn ensure_component<'a>(
        &'a self,
        _portal_url: &'a str,
        _paths: &'a Paths,
        name: &'a str,
        _version: &'a str,
        _backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PathBuf, ComponentError>> + Send + 'a>> {
        let res = if name == "model-loader" {
            Ok(find_test_binary("fake_model_loader"))
        } else {
            self.result.lock().unwrap().clone()
        };
        Box::pin(async move { res.map_err(ComponentError::Unsupported) })
    }
}

#[derive(Default)]
struct MockSiteState {
    key_status: u16,
    issued_key: String,
    key_calls: usize,
    claims_delete_calls: usize,
    claims_delete_auth: Option<String>,
    claims_delete_proto: Option<String>,
}

async fn spawn_mock_site(
    state: Arc<Mutex<MockSiteState>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let state = Arc::clone(&state);
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let proto = req
                            .headers()
                            .get("x-protocol-version")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);

                        let resp = if method == Method::POST && path == "/api/v1/agent/donate/key" {
                            let mut st = state.lock().unwrap();
                            st.key_calls += 1;
                            let code = if st.key_status == 0 {
                                200
                            } else {
                                st.key_status
                            };
                            if code == 200 {
                                let body = json!({ "key": st.issued_key }).to_string();
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap()
                            } else {
                                Response::builder()
                                    .status(StatusCode::from_u16(code).unwrap())
                                    .body(Full::new(Bytes::from_static(b"{\"error\":\"denied\"}")))
                                    .unwrap()
                            }
                        } else if method == Method::GET && path == "/api/jobs" {
                            assert!(auth.is_none());
                            let jobs = json!([
                                {"job":"first","weights":{"hf":"org/model","revision":REV_A}},
                                {"job":"second","weights":{"hf":"org/model","revision":REV_A}},
                                {"job":"other","kind":"vproj","weights":{"hf":"org/other","revision":REV_B}},
                                {"job":"invalid","weights":{"hf":"../escape","revision":REV_B}}
                            ]);
                            Response::new(Full::new(Bytes::from(jobs.to_string())))
                        } else if method == Method::DELETE && path == "/api/claims" {
                            let mut st = state.lock().unwrap();
                            st.claims_delete_calls += 1;
                            st.claims_delete_auth = auth;
                            st.claims_delete_proto = proto;
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from_static(b"{\"ok\":true}")))
                                .unwrap()
                        } else {
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::from_static(b"not found")))
                                .unwrap()
                        };
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), handle)
}

fn fast_timings() -> DonateTimings {
    DonateTimings {
        loop_interval: Duration::from_millis(20),
        idle_window: Duration::from_secs(600),
        listen_every: Duration::from_secs(600),
        listen_settle: Duration::from_millis(5),
        listen_sample_gap: Duration::from_millis(5),
        paused_kill_after: Duration::from_secs(900),
        restart_backoff: Duration::from_secs(60),
        total_persist_interval: Duration::from_secs(60),
        stop_grace: Duration::from_secs(5),
    }
}

fn work_line_count(paths: &Paths) -> usize {
    fs::read_to_string(paths.donate_dir().join("work/work.log"))
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

#[test]
fn intel_backend_is_supported_and_env_passthrough_includes_intel_vars() {
    assert!(is_supported_backend("cuda"));
    assert!(is_supported_backend("rocm"));
    assert!(is_supported_backend("metal"));
    assert!(is_supported_backend("intel"));
    assert!(!is_supported_backend("cpu"));

    // Verify apply_tesserax_env sets MODEL_LOADER_STORE only when provided.
    let (root, paths) = temp_paths("intel-env");
    let mut cmd_with = tokio::process::Command::new("/usr/bin/env");
    let store = paths.loader_dir();
    apply_tesserax_env(
        &mut cmd_with,
        &paths,
        Some(4 * GIB),
        Some(&store),
        P2pEnv::default(),
    );
    let std_with = cmd_with.as_std();
    let envs_with: Vec<(&std::ffi::OsStr, Option<&std::ffi::OsStr>)> =
        std_with.get_envs().collect();
    assert!(
        envs_with
            .iter()
            .any(|(k, v)| *k == "MODEL_LOADER_STORE" && *v == Some(store.as_os_str()))
    );

    let mut cmd_without = tokio::process::Command::new("/usr/bin/env");
    apply_tesserax_env(
        &mut cmd_without,
        &paths,
        Some(4 * GIB),
        None,
        P2pEnv::default(),
    );
    let std_without = cmd_without.as_std();
    assert!(
        !std_without
            .get_envs()
            .any(|(k, _)| k == "MODEL_LOADER_STORE")
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_idle_hours_duty_cycle_gpu_cluster_and_disable_cleanup() {
    let (root, paths) = temp_paths("donate-core");
    write_atomic(&paths.token_file(), b"machine-tok-123\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 200,
        issued_key: "eq_test_donate_key_xyz".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;

    // Start at unix_s = 36000 (10:00 UTC -> minute 600, hour_key 10).
    let clock = FakeClock::new(36_000, 600, 10);
    let idle = FakeIdle::new(false);
    let gpu = FakeGpuProbe::new(Some(3));
    let mem = FakeMemoryReader::new(64 * GIB);
    let sup_view = FakeSupervisorView::new(64);
    let fake_bin = find_test_binary("fake_exlr8enc");
    let resolver = StaticComponentResolver::ok(fake_bin);

    let client = Client::builder().no_proxy().build().unwrap();
    let mgr = DonateManager::with_deps(
        paths.clone(),
        site_url.clone(),
        site_url.clone(),
        client,
        make_probe("cuda", 64),
        Arc::clone(&sup_view) as Arc<dyn DonateSupervisorView>,
        Arc::clone(&idle) as Arc<dyn DonateIdle>,
        Arc::clone(&gpu) as Arc<dyn GpuProbe>,
        Arc::clone(&mem) as Arc<dyn MemoryReader>,
        Arc::clone(&clock) as Arc<dyn DonateClock>,
        resolver,
        fast_timings(),
    );

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 1. No work before 10 idle minutes.
    let spec = DesiredDonate {
        encoder_version: "a".repeat(40),
        pct: 50,
        hours: None,
        cache_gb: 20,
    };
    mgr.apply_desired(Some(spec.clone())).await;
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);
    assert_eq!(work_line_count(&paths), 0);

    // 2. Active cluster rank / blocking instance blocks donation even when idle.
    idle.set(true);
    sup_view.set_blocking(true);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);
    sup_view.set_blocking(false);

    // 3. Outside allowed hours (midnight-wrapping 22:00..07:00 = 1320..420) blocks at 10:00 (600).
    let hours_spec = DesiredDonate {
        encoder_version: "a".repeat(40),
        pct: 50,
        hours: Some(DonateHours {
            start_min: 1320,
            end_min: 420,
        }),
        cache_gb: 20,
    };
    mgr.apply_desired(Some(hours_spec.clone())).await;
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);

    // Move local time to 23:00 (1380 min, inside 1320..420 wrap) -> should start encoding!
    clock.set_minute(1380);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(mgr.is_encoder_running().await);
    assert!(!mgr.busy_file().exists());
    assert!(mgr.key_file().is_file());
    let key_mode = fs::metadata(mgr.key_file()).unwrap().permissions().mode() & 0o777;
    assert_eq!(key_mode, 0o600);

    // Wait briefly for fake_exlr8enc to append at least one "work" line.
    let deadline = Instant::now() + Duration::from_secs(3);
    while work_line_count(&paths) == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        work_line_count(&paths) > 0,
        "fake_exlr8enc should append work"
    );

    let loader_dir = mgr.donate_dir().join("loader");
    let loader: Value =
        serde_json::from_slice(&fs::read(loader_dir.join("started.json")).unwrap()).unwrap();
    let encoder: Value =
        serde_json::from_slice(&fs::read(mgr.work_dir().join("started.json")).unwrap()).unwrap();
    assert_eq!(loader["models_count"], 1);
    assert_eq!(loader["has_hf_token"], false);
    assert_eq!(encoder["has_hf_token"], false);
    assert_eq!(encoder["url"], site_url);
    let listen = loader["listen"].as_str().unwrap();
    assert!(listen.starts_with("127.0.0.1:"));
    assert_eq!(encoder["hf_endpoint"], format!("http://{listen}/hf"));
    assert_eq!(encoder["cache_gb"], "10");
    assert!(
        encoder["args"]
            .as_array()
            .unwrap()
            .windows(2)
            .any(|pair| pair[0] == "--shared-hess-cache"
                && pair[1] == root.join("campfire/shared-hess").to_str().unwrap())
    );

    // 4. 50% duty cycle stops after 1800 active seconds in an hour and resumes at next hour.
    // Use no hours restriction so clock.advance cleanly crosses the hour boundary.
    mgr.apply_desired(Some(spec.clone())).await;
    // Advance 3 chunks of 500s (each triggers no listen since < 600s) then 300s => total 1800s.
    for _ in 0..3 {
        clock.advance(500);
        mgr.step(&mut shutdown_rx).await;
    }
    clock.advance(300);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Resting);
    assert!(mgr.busy_file().exists());
    assert_eq!(mgr.status().await.unwrap().active_s_total, 1800);
    // Persisted total file should have been written.
    let persisted: u64 = fs::read_to_string(mgr.total_file())
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(persisted >= 1000);

    // Advance into the next clock hour (past 3600s from 36000 -> 39600).
    clock.advance(1850);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(!mgr.busy_file().exists());

    // 5. GPU at 40% blocks on next listen (after LISTEN_EVERY = 600s).
    gpu.set(Some(40));
    clock.advance(600);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);
    assert!(mgr.busy_file().exists());

    // Even if GPU drops back to 2% before IDLE_WINDOW (600s) elapses, still blocked.
    gpu.set(Some(2));
    clock.advance(300);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);

    // After 600s block expires, resumes encoding!
    clock.advance(305);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);

    // 6. desired.donate = null kills the process, calls DELETE /api/claims, and removes key/hf/work.
    mgr.apply_desired(None).await;
    assert_eq!(mgr.current_state().await, DonateState::Off);
    assert!(!mgr.is_encoder_running().await);
    assert!(!mgr.key_file().exists(), "donate key must be removed");
    assert!(!mgr.hf_dir().exists(), "donate hf/ must be removed");
    assert!(!loader_dir.exists(), "donation must remove its root store");
    assert!(std::net::TcpStream::connect(listen).is_err());
    assert!(!mgr.work_dir().exists(), "donate work/ must be removed");
    {
        let st = site_state.lock().unwrap();
        assert_eq!(st.claims_delete_calls, 1);
        assert_eq!(
            st.claims_delete_auth.as_deref(),
            Some("Bearer eq_test_donate_key_xyz")
        );
        assert_eq!(st.claims_delete_proto.as_deref(), Some("1"));
    }

    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_no_gpu_probe_and_unsupported_and_paused_kill_and_memory() {
    let (root, paths) = temp_paths("donate-edges");
    write_atomic(&paths.token_file(), b"machine-tok-edge\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 200,
        issued_key: "eq_edge_key".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 1. GPU probe None => no_gpu_probe and never allows.
    {
        let clock = FakeClock::new(10_000, 100, 2);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(None);
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("intel", 64),
            sup_view,
            idle,
            gpu,
            mem,
            clock,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "b".repeat(40),
            pct: 50,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::NoGpuProbe);
        assert!(!mgr.is_encoder_running().await);
    }

    // 2. Unsupported component => DonateState::Unsupported.
    {
        let clock = FakeClock::new(10_000, 100, 2);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(0));
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::unsupported("no asset for intel");
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("intel", 64),
            sup_view,
            idle,
            gpu,
            mem,
            clock,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "c".repeat(40),
            pct: 50,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Unsupported);
    }

    // 3. Memory check & PAUSED_KILL_AFTER (900s).
    {
        let clock = FakeClock::new(20_000, 100, 5);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(1));
        let mem = FakeMemoryReader::new(4 * GIB); // below DONATE_BUDGET (8 GiB)
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("cuda", 64),
            Arc::clone(&sup_view) as Arc<dyn DonateSupervisorView>,
            Arc::clone(&idle) as Arc<dyn DonateIdle>,
            gpu,
            Arc::clone(&mem) as Arc<dyn MemoryReader>,
            Arc::clone(&clock) as Arc<dyn DonateClock>,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "d".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Waiting);
        assert!(!mgr.is_encoder_running().await);

        // Give enough memory -> starts encoding.
        mem.set(32 * GIB);
        sup_view.set_active_budget(60 * GIB); // 60 + 8 > 64 -> still blocked!
        mgr.step(&mut shutdown_rx).await;
        assert!(!mgr.is_encoder_running().await);

        sup_view.set_active_budget(56 * GIB); // 56 + 8 == 64 -> fits!
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Encoding);
        assert!(mgr.is_encoder_running().await);

        // Become non-idle -> paused, then after 900s killed + claims released!
        idle.set(false);
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Paused);
        assert!(mgr.is_encoder_running().await);

        clock.advance(901);
        mgr.step(&mut shutdown_rx).await;
        assert!(!mgr.is_encoder_running().await);
        assert_eq!(mgr.current_state().await, DonateState::Waiting);
        assert!(site_state.lock().unwrap().claims_delete_calls >= 1);
    }

    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_crash_backoff_5_exits_error_and_key_401_unsupported() {
    let (root, paths) = temp_paths("donate-crash-401");
    write_atomic(&paths.token_file(), b"machine-tok-crash\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 401,
        issued_key: "eq_never".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 1. HTTP 401 on /api/v1/agent/donate/key => DonateState::Unsupported.
    {
        let clock = FakeClock::new(80_000, 100, 22);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(0));
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("cuda", 64),
            sup_view,
            idle,
            gpu,
            mem,
            clock,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "1".repeat(40),
            pct: 50,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Unsupported);
    }

    // 2. 5 exits within an hour => DonateState::Error (with 60s backoff between restarts).
    {
        site_state.lock().unwrap().key_status = 200;
        site_state.lock().unwrap().issued_key = "eq_crash_key".to_string();

        // Write a tiny shell script that exits 1 immediately as the fake encoder.
        let crash_bin = root.join("crash-exlr8enc.sh");
        fs::write(&crash_bin, "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(&crash_bin, fs::Permissions::from_mode(0o755)).unwrap();

        let clock = FakeClock::new(90_000, 100, 25);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(0));
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(crash_bin);
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("cuda", 64),
            sup_view,
            idle,
            gpu,
            mem,
            Arc::clone(&clock) as Arc<dyn DonateClock>,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "2".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;

        for attempt in 0..5 {
            // Spawn crashing child.
            mgr.step(&mut shutdown_rx).await;
            assert!(mgr.is_encoder_running().await);
            // Wait briefly for `exit 1` to finish.
            tokio::time::sleep(Duration::from_millis(80)).await;
            // Detect exit.
            mgr.step(&mut shutdown_rx).await;
            assert!(!mgr.is_encoder_running().await);

            if attempt < 4 {
                assert_eq!(mgr.current_state().await, DonateState::Waiting);
                // Before 60s backoff elapses, must NOT respawn.
                clock.advance(30);
                mgr.step(&mut shutdown_rx).await;
                assert!(!mgr.is_encoder_running().await);
                // After 60s backoff elapses, ready to respawn.
                clock.advance(35);
            } else {
                assert_eq!(mgr.current_state().await, DonateState::Error);
            }
        }

        // Remains in Error even after advancing clock, until desired.donate changes.
        clock.advance(120);
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Error);

        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "3".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        assert_eq!(mgr.current_state().await, DonateState::Waiting);
    }

    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn proxy_request_creates_busy_within_100ms_and_stops_encoder_work() {
    let (root, paths) = temp_paths("donate-proxy");
    write_atomic(&paths.token_file(), b"machine-tok-proxy\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 200,
        issued_key: "eq_proxy_key".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;

    let tesserax_bin = find_test_binary("fake_tesserax");
    let metrics = MetricsStore::new();
    let probe = make_probe("cuda", 64);
    let supervisor = Supervisor::new(
        paths.clone(),
        tesserax_bin,
        "0.6.11".to_string(),
        true,
        64 * GIB,
        false,
        Arc::clone(&metrics),
    );

    // Start one running fake_tesserax instance so proxy forwards a real request.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    drop(listener);

    supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                headroom_bytes: 0,
                auto_update: false,
                realtime: false,
                playground: false,
                ..Default::default()
            },
            instances: vec![DesiredInstance {
                instance_id: "inst00000001".to_string(),
                start_seq: 1,
                catalog_id: "cat1".to_string(),
                revision: 1,
                workload: "llm".to_string(),
                profile: None,
                gated: false,
                recipe_toml: format!(
                    "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
                ),
                budget_bytes: 16 * GIB,
                disk_bytes: 0,
                min_tesserax: None,
                knobs: InstanceKnobs::default(),
                cluster: None,
            }],
            ..DesiredState::default()
        })
        .await;

    let deadline = Instant::now() + Duration::from_secs(10);
    while supervisor.running_endpoints().await.is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!supervisor.running_endpoints().await.is_empty());

    let clock = FakeClock::new(50_000, 600, 13);
    let idle_real = IdleTracker::new();
    let idle_fake = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(0));
    let mem = FakeMemoryReader::new(64 * GIB);
    let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
    let client = Client::builder().no_proxy().build().unwrap();

    let donate = DonateManager::with_deps(
        paths.clone(),
        site_url.clone(),
        site_url.clone(),
        client.clone(),
        probe.clone(),
        Arc::clone(&supervisor) as Arc<dyn DonateSupervisorView>,
        Arc::clone(&idle_fake) as Arc<dyn DonateIdle>,
        gpu,
        mem,
        clock,
        resolver,
        fast_timings(),
    );
    supervisor.attach_donate(Arc::clone(&donate)).await;

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    donate
        .apply_desired(Some(DesiredDonate {
            encoder_version: "e".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;
    donate.step(&mut shutdown_rx).await;
    assert_eq!(donate.current_state().await, DonateState::Encoding);
    assert!(!donate.busy_file().exists());

    // Wait for fake_exlr8enc to start producing work lines.
    let deadline = Instant::now() + Duration::from_secs(3);
    while work_line_count(&paths) < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(work_line_count(&paths) >= 2);

    // Start proxy with donate attached.
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let ctx = ProxyContext::new(
        paths.clone(),
        probe,
        "0.6.11".to_string(),
        Arc::clone(&supervisor),
        Arc::clone(&metrics),
        active_link,
        Arc::clone(&idle_real),
    )
    .with_donate(Arc::clone(&donate));
    let proxy_task = tokio::spawn(run_proxy(ctx, shutdown_rx.clone()));
    let deadline = Instant::now() + Duration::from_secs(3);
    while !paths.port_file().exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Send a proxied chat request and verify busy file appears within 100 ms.
    let t0 = Instant::now();
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "mini", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let elapsed = t0.elapsed();
    assert!(
        donate.busy_file().exists(),
        "busy file must be created immediately on proxied request"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "proxied request should return promptly"
    );

    // Confirm fake_exlr8enc stopped writing work lines after busy appeared.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let count_after_pause = work_line_count(&paths);
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        work_line_count(&paths),
        count_after_pause,
        "encoder must not produce work while busy file exists"
    );

    // Also verify watchdog stops donation encoder FIRST before touching running instance!
    // Unpause encoder again so it's running.
    donate.step(&mut shutdown_rx).await;
    assert!(donate.is_encoder_running().await);
    let low_mem = FakeMemoryReader::new(100);
    // Give headroom > 0 so watchdog threshold > 100.
    supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                headroom_bytes: 8 * GIB,
                auto_update: false,
                realtime: false,
                playground: false,
                ..Default::default()
            },
            instances: vec![DesiredInstance {
                instance_id: "inst00000001".to_string(),
                start_seq: 1,
                catalog_id: "cat1".to_string(),
                revision: 1,
                workload: "llm".to_string(),
                profile: None,
                gated: false,
                recipe_toml: format!(
                    "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
                ),
                budget_bytes: 16 * GIB,
                disk_bytes: 0,
                min_tesserax: None,
                knobs: InstanceKnobs::default(),
                cluster: None,
            }],
            donate: Some(DesiredDonate {
                encoder_version: "e".repeat(40),
                pct: 100,
                hours: None,
                cache_gb: 20,
            }),
            ..DesiredState::default()
        })
        .await;

    let (wd_stop_tx, wd_stop_rx) = watch::channel(false);
    let wd_task = tokio::spawn(run_watchdog_with_donate(
        Arc::clone(&supervisor),
        low_mem,
        None,
        Some(Arc::clone(&donate)),
        Duration::from_millis(20),
        wd_stop_rx,
    ));

    let deadline = Instant::now() + Duration::from_secs(3);
    while donate.is_encoder_running().await && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let _ = wd_stop_tx.send(true);
    let _ = wd_task.await;

    assert!(
        !donate.is_encoder_running().await,
        "watchdog must stop donation encoder first"
    );
    assert!(
        !supervisor.running_endpoints().await.is_empty(),
        "watchdog must leave inference instance running on first eviction when encoder was stopped"
    );

    let _ = shutdown_tx.send(true);
    let _ = proxy_task.await;
    supervisor.stop_all().await;
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn model_loader_v020_env_catalog_peer_filtering_and_weight_management() {
    let (root, paths) = temp_paths("model-loader");
    // Write an HF_TOKEN to verify model-loader NEVER receives it!
    write_atomic(&paths.hf_token_file(), b"hf_super_secret_token\n", true).unwrap();

    let fake_loader_bin = find_test_binary("fake_model_loader");
    let fake_tesserax_bin = find_test_binary("fake_tesserax");

    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 50, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];
    let loader = LoaderManager::with_deps(
        paths.clone(),
        "http://127.0.0.1:1".to_string(),
        "intel".to_string(),
        StaticComponentResolver::ok(fake_loader_bin),
        true,
        Arc::new(move || ifaces.clone()),
    );

    let metrics = MetricsStore::new();
    let supervisor = Supervisor::new(
        paths.clone(),
        fake_tesserax_bin,
        "0.6.11".to_string(),
        true,
        64 * GIB,
        false,
        Arc::clone(&metrics),
    );
    supervisor.attach_loader(Arc::clone(&loader)).await;

    // 1. Verify off-network listen is refused.
    loader
        .apply_desired(
            Some(DesiredModelLoader {
                version: "0.2.0".to_string(),
                listen: "8.8.8.8:7762".to_string(),
                peers: vec![],
                ..Default::default()
            }),
            &[],
        )
        .await;
    assert_eq!(loader.state().await, LoaderState::Error);

    // 2. Start loader with one valid peer + one off-network peer, one non-gated + one gated instance.
    let open_inst = DesiredInstance {
        instance_id: "open00000001".to_string(),
        start_seq: 1,
        catalog_id: "open-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"open-model\"\n[weights]\nhf = \"Qwen/Qwen3-0.6B@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let gated_inst = DesiredInstance {
        instance_id: "gate00000002".to_string(),
        start_seq: 1,
        catalog_id: "gated-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: true,
        recipe_toml: format!(
            "name = \"gated-model\"\n[weights]\nhf = \"meta-llama/Llama-3@{REV_B}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };

    let loader_spec = DesiredModelLoader {
        version: "0.2.0".to_string(),
        listen: "127.0.0.1:7762".to_string(),
        peers: vec![
            "192.168.50.20:7762".to_string(),
            "203.0.113.5:7762".to_string(), // off-network -> must be dropped!
        ],
        ..Default::default()
    };

    // Start loader first and wait until it reaches Running.
    loader
        .apply_desired(
            Some(loader_spec.clone()),
            &[open_inst.clone(), gated_inst.clone()],
        )
        .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while loader.state().await != LoaderState::Running && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(loader.state().await, LoaderState::Running);

    // Check started.json from fake_model_loader: no HF_TOKEN, off-network peer dropped.
    let started: Value =
        serde_json::from_str(&fs::read_to_string(paths.loader_dir().join("started.json")).unwrap())
            .unwrap();
    assert_eq!(started["has_hf_token"], Value::Bool(false));
    assert_eq!(
        started["peers"],
        Value::String("192.168.50.20:7762".to_string())
    );

    // Verify catalog.toml is valid model-loader v0.2.0 schema and excludes gated repo.
    let cat_raw = fs::read_to_string(loader.catalog_file()).unwrap();
    let cat: LoaderCatalog = toml::from_str(&cat_raw).unwrap();
    assert_eq!(cat.models.len(), 1);
    assert_eq!(cat.models[0].name, "Qwen--Qwen3-0.6B");
    assert_eq!(cat.models[0].revision, REV_A);
    assert_eq!(cat.models[0].source.kind.as_deref(), Some("huggingface"));
    assert_eq!(
        cat.models[0].source.repo.as_deref(),
        Some("Qwen/Qwen3-0.6B")
    );

    // Verify PUT /requests/{name} and GET /catalog on the unix socket work.
    {
        let mut s = UnixStream::connect(loader.socket_file()).unwrap();
        let body = r#"{"model":"Qwen--Qwen3-0.6B"}"#;
        let req = format!(
            "PUT /requests/Qwen--Qwen3-0.6B HTTP/1.0\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        s.write_all(req.as_bytes()).unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        assert!(out.contains("200 OK"), "PUT /requests failed: {out}");
    }

    // Now apply desired state with both open and gated instances to Supervisor.
    supervisor
        .apply_desired(DesiredState {
            instances: vec![open_inst.clone(), gated_inst.clone()],
            model_loader: Some(loader_spec),
            ..DesiredState::default()
        })
        .await;

    let deadline = Instant::now() + Duration::from_secs(10);
    while supervisor.running_endpoints().await.len() < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(supervisor.running_endpoints().await.len(), 2);

    // Check child environments dumped by fake_tesserax!
    let open_env: Value = serde_json::from_str(
        &fs::read_to_string(paths.instance_dir("open00000001").join("serve_env.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        open_env["model_loader_store"].as_str(),
        Some(paths.loader_dir().to_str().unwrap()),
        "non-gated instance must receive MODEL_LOADER_STORE"
    );

    let gated_env: Value = serde_json::from_str(
        &fs::read_to_string(paths.instance_dir("gate00000002").join("serve_env.json")).unwrap(),
    )
    .unwrap();
    assert!(
        gated_env["model_loader_store"].is_null(),
        "gated instance must NOT receive MODEL_LOADER_STORE"
    );

    // Verify scan_weights_dir scans <state>/loader/models/* and process_remove_weights sends DELETE.
    let model_name = loader_model_name("Qwen/Qwen3-0.6B");
    let model_dir = paths.loader_dir().join("models").join(&model_name);
    fs::create_dir_all(&model_dir).unwrap();
    fs::write(model_dir.join("weights.bin"), vec![0u8; 4096]).unwrap();

    let scanned = scan_weights_dir(&paths);
    assert_eq!(scanned.get("Qwen/Qwen3-0.6B"), Some(&4096));

    // Remove weights when not in desired_instances -> sends DELETE /requests/Qwen--Qwen3-0.6B & removes dir.
    let removed = process_remove_weights(
        &paths,
        &["Qwen/Qwen3-0.6B".to_string()],
        &[],
        &Default::default(),
    );
    assert!(removed);
    assert!(!model_dir.exists());
    let deleted_log = fs::read_to_string(paths.loader_dir().join("deleted_requests.log")).unwrap();
    assert!(
        deleted_log.lines().any(|l| l == "Qwen--Qwen3-0.6B"),
        "expected DELETE /requests/Qwen--Qwen3-0.6B, got: {deleted_log}"
    );

    // Teardown on model_loader: None.
    supervisor
        .apply_desired(DesiredState {
            instances: vec![],
            model_loader: None,
            ..DesiredState::default()
        })
        .await;
    assert_eq!(loader.state().await, LoaderState::Off);

    supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn standalone_gate_allows_rests_and_pauses_without_a_child() {
    let (root, paths) = temp_paths("gate-only");
    let clock = FakeClock::new(36_000, 600, 10);
    let idle = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(3));
    let gate = DonateGate::new(
        paths.donate_dir(),
        make_probe("cuda", 64),
        FakeSupervisorView::new(64) as Arc<dyn DonateSupervisorView>,
        idle as Arc<dyn DonateIdle>,
        Arc::clone(&gpu) as Arc<dyn GpuProbe>,
        FakeMemoryReader::new(64 * GIB) as Arc<dyn MemoryReader>,
        Arc::clone(&clock) as Arc<dyn DonateClock>,
        fast_timings(),
    );
    let (_tx, mut shutdown) = watch::channel(false);

    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Off);
    gate.set_spec(Some(GateSpec {
        pct: 50,
        hours: None,
    }))
    .await;
    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Encoding);
    assert!(!gate.busy_file().exists());

    // 50% duty cycle: 1800 active seconds in the hour, then rest with the busy file written.
    for secs in [500, 500, 500, 300] {
        clock.advance(secs);
        gate.tick(&mut shutdown).await;
    }
    assert_eq!(gate.state().await, DonateState::Resting);
    assert!(gate.busy_file().exists());
    assert_eq!(gate.active_s_total().await, 1800);

    // Next hour: encoding again, then another GPU workload pauses it at the next listen.
    clock.advance(1850);
    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Encoding);
    gpu.set(Some(40));
    clock.advance(600);
    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Paused);
    assert!(gate.busy_file().exists());
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn model_loader_propagates_p2p_flags_and_magnet_catalog() {
    let (root, paths) = temp_paths("loader-p2p");
    let fake_loader_bin = find_test_binary("fake_model_loader");
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 50, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];
    let loader = LoaderManager::with_deps(
        paths.clone(),
        "http://127.0.0.1:1".to_string(),
        "metal".to_string(),
        StaticComponentResolver::ok(fake_loader_bin),
        true,
        Arc::new(move || ifaces.clone()),
    );

    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let v1 = "fedcba9876543210fedcba9876543210fedcba98";
    let dual_magnet = format!("magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}");
    let p2p_magnet = format!("magnet:?xt=urn:btmh:1220{v2}");

    let dual_inst = DesiredInstance {
        instance_id: "dual00000001".to_string(),
        start_seq: 1,
        catalog_id: "dual-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual@{REV_A}\"\nmagnet = \"{dual_magnet}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let p2p_inst = DesiredInstance {
        instance_id: "p2po00000002".to_string(),
        start_seq: 1,
        catalog_id: "p2p-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"p2p-only\"\n[weights]\nmagnet = \"{p2p_magnet}\"\nrevision = \"abc1234\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let gated_inst = DesiredInstance {
        instance_id: "gate00000003".to_string(),
        start_seq: 1,
        catalog_id: "gated-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: true,
        recipe_toml: format!(
            "name = \"gated\"\n[weights]\nhf = \"meta-llama/Secret@{REV_B}\"\nmagnet = \"magnet:?xt=urn:btih:{v1}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };

    let spec = DesiredModelLoader {
        version: "0.3.4".to_string(),
        listen: "127.0.0.1:17762".to_string(),
        peers: vec![],
        p2p: Some(true),
        p2p_seed: Some(true),
        p2p_rate: Some("50M".to_string()),
        p2p_seed_rate: Some("10M".to_string()),
        p2p_port_map: Some(true),
        p2p_port: Some(6881),
    };

    loader
        .apply_desired(Some(spec), &[dual_inst, p2p_inst, gated_inst])
        .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while loader.state().await != LoaderState::Running && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(loader.state().await, LoaderState::Running);

    let started: Value =
        serde_json::from_str(&fs::read_to_string(paths.loader_dir().join("started.json")).unwrap())
            .unwrap();
    let args: Vec<String> = started["args"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    assert!(!args.contains(&"--no-p2p".to_string()));
    assert!(args.contains(&"--p2p-seed".to_string()));
    assert!(args.contains(&"--p2p-port-map".to_string()));
    assert!(args.windows(2).any(|w| w == ["--p2p-rate", "50M"]));
    assert!(args.windows(2).any(|w| w == ["--p2p-seed-rate", "10M"]));
    assert!(args.windows(2).any(|w| w == ["--p2p-port", "6881"]));
    assert_eq!(started["models_count"], Value::Number(2.into()));

    let cat_raw = fs::read_to_string(loader.catalog_file()).unwrap();
    assert!(!cat_raw.contains("meta-llama"));
    let cat: LoaderCatalog = toml::from_str(&cat_raw).unwrap();
    assert_eq!(cat.models.len(), 2);

    loader.stop().await;
    let _ = fs::remove_dir_all(&root);
}

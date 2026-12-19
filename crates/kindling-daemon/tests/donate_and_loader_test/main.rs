#![cfg(unix)]

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling_components::components::ComponentError;
use kindling_components::loader::{LoaderCatalog, LoaderManager, loader_model_name};
use kindling_components::net::Interface;
use kindling_core::gpu::GpuProbe;
use kindling_core::machine::{MachineProbe, P2pEnv, apply_tesserax_env, is_supported_backend};
use kindling_core::metrics::MetricsStore;
use kindling_core::paths::{InstallMode, Paths, write_atomic};
use kindling_core::proto::{
    DesiredDonate, DesiredInstance, DesiredModelLoader, DesiredSettings, DesiredState, DonateHours,
    DonateState, InstanceKnobs, LoaderState, MachineInventory,
};
use kindling_daemon::link::ActiveLink;
use kindling_daemon::proxy::{IdleTracker, ProxyContext, run_proxy};
use kindling_runtime::donate::{
    ComponentResolver, DonateClock, DonateGate, DonateIdle, DonateManager,
    DonateSupervisorSnapshot, DonateSupervisorView, DonateTimings, GateSpec,
};
use kindling_runtime::guard::{
    MemoryReader, process_remove_weights, run_watchdog_with_donate, scan_weights_dir,
};
use kindling_runtime::supervisor::Supervisor;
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
use std::path::{Path, PathBuf};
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
    // Short path: macOS caps socket `sun_path` at 104 bytes.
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
    if name == "fake_exlr8enc" {
        cmd.args(["-p", "kindling-runtime"]);
    } else {
        cmd.args(["-p", "kindling-components"]);
    }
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
        class: String::new(),
        ram_step: 0,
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

fn donate_spec(version: &str, pct: u8) -> DesiredDonate {
    DesiredDonate {
        encoder_version: version.repeat(40),
        pct,
        hours: None,
        cache_gb: 20,
    }
}

fn mock_site(status: u16, key: &str) -> Arc<Mutex<MockSiteState>> {
    Arc::new(Mutex::new(MockSiteState {
        key_status: status,
        issued_key: key.to_string(),
        ..Default::default()
    }))
}

fn idle_manager(
    paths: &Paths,
    url: &str,
    client: &Client,
    backend: &str,
    gpu: Option<u8>,
    clock: Arc<FakeClock>,
    resolver: Arc<StaticComponentResolver>,
) -> Arc<DonateManager> {
    DonateManager::with_deps(
        paths.clone(),
        url.to_string(),
        url.to_string(),
        client.clone(),
        make_probe(backend, 64),
        FakeSupervisorView::new(64),
        FakeIdle::new(true),
        FakeGpuProbe::new(gpu),
        FakeMemoryReader::new(64 * GIB),
        clock,
        resolver,
        fast_timings(),
    )
}

async fn expect_waiting(mgr: &DonateManager, shutdown: &mut watch::Receiver<bool>) {
    mgr.step(shutdown).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);
}

fn loader_instance(
    id: &str,
    catalog: &str,
    gated: bool,
    budget_bytes: u64,
    recipe_toml: String,
) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq: 1,
        catalog_id: catalog.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated,
        recipe_toml,
        budget_bytes,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    }
}

fn test_loader(paths: &Paths, backend: &str) -> Arc<LoaderManager> {
    let fake_loader_bin = find_test_binary("fake_model_loader");
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 50, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];
    LoaderManager::with_deps(
        paths.clone(),
        "http://127.0.0.1:1".to_string(),
        backend.to_string(),
        StaticComponentResolver::ok(fake_loader_bin),
        true,
        Arc::new(move || ifaces.clone()),
    )
}

async fn running_loader(loader: &LoaderManager, paths: &Paths) -> Value {
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while loader.state().await != LoaderState::Running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(loader.state().await, LoaderState::Running);

    let started: Value =
        serde_json::from_str(&fs::read_to_string(paths.loader_dir().join("started.json")).unwrap())
            .unwrap();
    started
}

fn check_store(paths: &Paths) {
    let mut cmd_with = tokio::process::Command::new("/usr/bin/env");
    let store = paths.loader_dir();
    apply_tesserax_env(
        &mut cmd_with,
        paths,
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
}

fn check_no_store(paths: &Paths) {
    let mut cmd_without = tokio::process::Command::new("/usr/bin/env");
    apply_tesserax_env(
        &mut cmd_without,
        paths,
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
}

fn duty_manager(
    paths: &Paths,
    site_url: &str,
    clock: &Arc<FakeClock>,
    idle: &Arc<FakeIdle>,
    gpu: &Arc<FakeGpuProbe>,
    sup_view: &Arc<FakeSupervisorView>,
) -> Arc<DonateManager> {
    let mem = FakeMemoryReader::new(64 * GIB);
    let fake_bin = find_test_binary("fake_exlr8enc");
    let resolver = StaticComponentResolver::ok(fake_bin);

    let client = Client::builder().no_proxy().build().unwrap();
    DonateManager::with_deps(
        paths.clone(),
        site_url.to_string(),
        site_url.to_string(),
        client,
        make_probe("cuda", 64),
        Arc::clone(sup_view) as Arc<dyn DonateSupervisorView>,
        Arc::clone(idle) as Arc<dyn DonateIdle>,
        Arc::clone(gpu) as Arc<dyn GpuProbe>,
        Arc::clone(&mem) as Arc<dyn MemoryReader>,
        Arc::clone(clock) as Arc<dyn DonateClock>,
        resolver,
        fast_timings(),
    )
}

async fn check_waiting(
    mgr: &Arc<DonateManager>,
    paths: &Paths,
    idle: &FakeIdle,
    sup_view: &FakeSupervisorView,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> DesiredDonate {
    // No work before 10 idle minutes.
    let spec = donate_spec("a", 50);
    mgr.apply_desired(Some(spec.clone())).await;
    expect_waiting(mgr, shutdown_rx).await;
    assert_eq!(work_line_count(paths), 0);

    // A blocking instance stops donation even when idle.
    idle.set(true);
    sup_view.set_blocking(true);
    expect_waiting(mgr, shutdown_rx).await;
    sup_view.set_blocking(false);

    // Outside 22:00..07:00 (wraps midnight) blocks at 10:00.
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
    expect_waiting(mgr, shutdown_rx).await;
    spec
}

async fn start_encoding(
    mgr: &Arc<DonateManager>,
    paths: &Paths,
    clock: &FakeClock,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    // 23:00 is inside the window, so encoding starts.
    clock.set_minute(1380);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(mgr.is_encoder_running().await);
    assert!(!mgr.busy_file().exists());
    assert!(mgr.key_file().is_file());
    let key_mode = fs::metadata(mgr.key_file()).unwrap().permissions().mode() & 0o777;
    assert_eq!(key_mode, 0o600);

    // Wait for fake_exlr8enc to append a "work" line.
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while work_line_count(paths) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        work_line_count(paths) > 0,
        "fake_exlr8enc should append work"
    );
}

fn check_encoder(mgr: &Arc<DonateManager>, root: &Path, site_url: &str) -> (PathBuf, String) {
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
    let listen = listen.to_string();
    (loader_dir, listen)
}

async fn check_rest(
    mgr: &Arc<DonateManager>,
    clock: &FakeClock,
    spec: DesiredDonate,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    // 50% duty cycle: stop at 1800s/hour, resume next hour.
    mgr.apply_desired(Some(spec.clone())).await;
    // 3x500s (under 600s listen) + 300s = 1800s.
    for _ in 0..3 {
        clock.advance(500);
        mgr.step(shutdown_rx).await;
    }
    clock.advance(300);
    mgr.step(shutdown_rx).await;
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

    // Advance into the next clock hour.
    clock.advance(1850);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(!mgr.busy_file().exists());
}

async fn check_gpu(
    mgr: &Arc<DonateManager>,
    clock: &FakeClock,
    gpu: &FakeGpuProbe,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    // GPU at 40% blocks on next listen (600s).
    gpu.set(Some(40));
    clock.advance(600);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);
    assert!(mgr.busy_file().exists());

    // Still blocked at 2% until IDLE_WINDOW (600s) passes.
    gpu.set(Some(2));
    clock.advance(300);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);

    // After 600s block expires, resumes encoding!
    clock.advance(305);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
}

async fn disable_donate(
    mgr: &Arc<DonateManager>,
    loader_dir: &Path,
    listen: &str,
    site_state: &Mutex<MockSiteState>,
) {
    // `donate = null` kills, deletes claims, removes key/hf/work.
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
}

async fn serve_mini(paths: &Paths) -> (Arc<Supervisor>, Arc<MetricsStore>, MachineProbe, u16) {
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

    // A running fake instance so proxy forwards a real request.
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
            instances: vec![loader_instance("inst00000001","cat1",false,16 * GIB,format!(
                    "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
                ))],
            ..DesiredState::default()
        })
        .await;

    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while supervisor.running_endpoints().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(!supervisor.running_endpoints().await.is_empty());
    (supervisor, metrics, probe, proxy_port)
}

async fn attach_donate(
    paths: &Paths,
    site_url: &str,
    probe: &MachineProbe,
    supervisor: &Arc<Supervisor>,
) -> (Arc<DonateManager>, Arc<IdleTracker>, Client) {
    let clock = FakeClock::new(50_000, 600, 13);
    let idle_real = IdleTracker::new();
    let idle_fake = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(0));
    let mem = FakeMemoryReader::new(64 * GIB);
    let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
    let client = Client::builder().no_proxy().build().unwrap();

    let donate = DonateManager::with_deps(
        paths.clone(),
        site_url.to_string(),
        site_url.to_string(),
        client.clone(),
        probe.clone(),
        Arc::clone(supervisor) as Arc<dyn DonateSupervisorView>,
        Arc::clone(&idle_fake) as Arc<dyn DonateIdle>,
        gpu,
        mem,
        clock,
        resolver,
        fast_timings(),
    );
    supervisor.attach_donate(Arc::clone(&donate)).await;
    (donate, idle_real, client)
}

async fn wait_encoding(
    donate: &Arc<DonateManager>,
    paths: &Paths,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    donate.apply_desired(Some(donate_spec("e", 100))).await;
    donate.step(shutdown_rx).await;
    assert_eq!(donate.current_state().await, DonateState::Encoding);
    assert!(!donate.busy_file().exists());

    // Wait for fake_exlr8enc to start producing work lines.
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while work_line_count(paths) < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(work_line_count(paths) >= 2);
}

async fn start_proxy(
    paths: &Paths,
    probe: MachineProbe,
    supervisor: &Arc<Supervisor>,
    metrics: &Arc<MetricsStore>,
    idle_real: &Arc<IdleTracker>,
    donate: &Arc<DonateManager>,
    shutdown_rx: &watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    // Start proxy with donate attached.
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let ctx = ProxyContext::new(
        paths.clone(),
        probe,
        "0.6.11".to_string(),
        Arc::clone(supervisor),
        Arc::clone(metrics),
        active_link,
        Arc::clone(idle_real),
    )
    .with_donate(Arc::clone(donate));
    let proxy_task = tokio::spawn(run_proxy(ctx, shutdown_rx.clone()));
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while !paths.port_file().exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    proxy_task
}

async fn check_pause(client: &Client, proxy_port: u16, donate: &Arc<DonateManager>, paths: &Paths) {
    // A proxied chat must write the busy file within 100ms.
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
    let count_after_pause = work_line_count(paths);
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        work_line_count(paths),
        count_after_pause,
        "encoder must not produce work while busy file exists"
    );
}

async fn enable_gate(gate: &DonateGate, shutdown: &mut watch::Receiver<bool>) {
    assert_eq!(gate.tick(shutdown).await, DonateState::Off);
    gate.set_spec(Some(GateSpec {
        pct: 50,
        hours: None,
    }))
    .await;
    assert_eq!(gate.tick(shutdown).await, DonateState::Encoding);
    assert!(!gate.busy_file().exists());
}

async fn gate_rest(gate: &DonateGate, shutdown: &mut watch::Receiver<bool>, clock: &FakeClock) {
    // 1800 active seconds, then rest with busy file written.
    for secs in [500, 500, 500, 300] {
        clock.advance(secs);
        gate.tick(shutdown).await;
    }
    assert_eq!(gate.state().await, DonateState::Resting);
    assert!(gate.busy_file().exists());
    assert_eq!(gate.active_s_total().await, 1800);
}

async fn gate_resume(
    gate: &DonateGate,
    shutdown: &mut watch::Receiver<bool>,
    clock: &FakeClock,
    gpu: &FakeGpuProbe,
) {
    // Next hour encodes again until another GPU workload appears.
    clock.advance(1850);
    assert_eq!(gate.tick(shutdown).await, DonateState::Encoding);
    gpu.set(Some(40));
    clock.advance(600);
    assert_eq!(gate.tick(shutdown).await, DonateState::Paused);
    assert!(gate.busy_file().exists());
}

mod donate_test;
mod loader_test;

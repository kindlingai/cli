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

mod donate_test;
mod loader_test;

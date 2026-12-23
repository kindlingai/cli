use crate::find_test_binary;
use crate::guard::MockMemoryReader;
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling_components::components::{ComponentError, ManagerDeps};
use kindling_components::loader::LoaderManager;
use kindling_components::net::Interface;
use kindling_core::gpu::GpuProbe;
use kindling_core::machine::{MachineProbe, is_supported_backend};
use kindling_core::metrics::MetricsStore;
use kindling_core::proto::{
    DesiredDonate, DesiredInstance, DesiredModelLoader, InstanceKnobs, MachineInventory,
};
use kindling_daemon::link::ActiveLink;
use kindling_daemon::proxy::{IdleTracker, daemon_proxy_context, run_proxy, with_donate};
use kindling_local::paths::{InstallMode, Paths};
use kindling_runtime::donate::{
    ComponentResolver, DonateClock, DonateGate, DonateIdle, DonateManager,
    DonateSupervisorSnapshot, DonateSupervisorView, DonateTimings,
};
use kindling_runtime::guard::MemoryReader;
use kindling_runtime::supervisor::Supervisor;
use reqwest::Client;
use serde_json::json;
use std::convert::Infallible;
use std::fs;
use std::future::Future;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};

pub mod loader;

pub const GIB: u64 = 1u64 << 30;

pub const REV_A: &str = "0123456789abcdef0123456789abcdef01234567";

const REV_B: &str = "fedcba9876543210fedcba9876543210fedcba98";

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

pub fn temp_paths(prefix: &str) -> (PathBuf, Paths) {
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

pub fn make_probe(backend: &str, total_gb: u64) -> MachineProbe {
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
            class: None,
            ram_step: None,
        },
        device_free_bytes: Some(total_gb * GIB),
        host_available_bytes: total_gb * GIB,
        supported: is_supported_backend(backend),
        class: String::new(),
        ram_step: 0,
    }
}

pub struct FakeClock {
    pub unix_s: AtomicI64,
    pub minute_of_day: AtomicU16,
    pub hour_key: AtomicI64,
}

impl FakeClock {
    pub fn new(unix_s: i64, minute_of_day: u16, hour_key: i64) -> Arc<Self> {
        Arc::new(Self {
            unix_s: AtomicI64::new(unix_s),
            minute_of_day: AtomicU16::new(minute_of_day),
            hour_key: AtomicI64::new(hour_key),
        })
    }

    pub fn advance(&self, secs: i64) {
        let next = self.unix_s.fetch_add(secs, Ordering::SeqCst) + secs;
        let total_min = (next.div_euclid(60)).rem_euclid(1440) as u16;
        self.minute_of_day.store(total_min, Ordering::SeqCst);
        self.hour_key.store(next.div_euclid(3600), Ordering::SeqCst);
    }

    pub fn set_minute(&self, minute: u16) {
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

pub struct FakeIdle {
    pub idle: AtomicBool,
}

impl FakeIdle {
    pub fn new(initial: bool) -> Arc<Self> {
        Arc::new(Self {
            idle: AtomicBool::new(initial),
        })
    }

    pub fn set(&self, v: bool) {
        self.idle.store(v, Ordering::SeqCst);
    }
}

impl DonateIdle for FakeIdle {
    fn is_idle_for(&self, _window: Duration) -> bool {
        self.idle.load(Ordering::SeqCst)
    }
}

pub struct FakeGpuProbe {
    pub value: Mutex<Option<u8>>,
}

impl FakeGpuProbe {
    pub fn new(initial: Option<u8>) -> Arc<Self> {
        Arc::new(Self {
            value: Mutex::new(initial),
        })
    }

    pub fn set(&self, val: Option<u8>) {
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

pub struct FakeSupervisorView {
    pub snapshot: Mutex<DonateSupervisorSnapshot>,
}

impl FakeSupervisorView {
    pub fn new(total_gb: u64) -> Arc<Self> {
        Arc::new(Self {
            snapshot: Mutex::new(DonateSupervisorSnapshot {
                active_budget_sum: 0,
                has_blocking_instance: false,
                headroom_bytes: 0,
                total_memory_bytes: total_gb * GIB,
            }),
        })
    }

    pub fn set_blocking(&self, blocking: bool) {
        self.snapshot.lock().unwrap().has_blocking_instance = blocking;
    }

    pub fn set_active_budget(&self, bytes: u64) {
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

pub struct StaticComponentResolver {
    pub result: Mutex<Result<PathBuf, String>>,
}

impl StaticComponentResolver {
    pub fn ok(path: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            result: Mutex::new(Ok(path)),
        })
    }

    pub fn unsupported(msg: &str) -> Arc<Self> {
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
pub struct MockSiteState {
    pub key_status: u16,
    pub issued_key: String,
    pub key_calls: usize,
    pub claims_delete_calls: usize,
    pub claims_delete_auth: Option<String>,
    pub claims_delete_proto: Option<String>,
}

pub async fn spawn_mock_site(
    observe_jobs: fn(Option<&str>),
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
                            observe_jobs(auth.as_deref());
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

pub fn fast_timings() -> DonateTimings {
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

pub fn work_line_count(paths: &Paths) -> usize {
    fs::read_to_string(paths.donate_dir().join("work/work.log"))
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

pub fn donate_spec(version: &str, pct: u8) -> DesiredDonate {
    DesiredDonate {
        encoder_version: version.repeat(40),
        pct,
        hours: None,
        cache_gb: 20,
    }
}

pub fn mock_site(status: u16, key: &str) -> Arc<Mutex<MockSiteState>> {
    Arc::new(Mutex::new(MockSiteState {
        key_status: status,
        issued_key: key.to_string(),
        ..Default::default()
    }))
}

pub fn idle_manager(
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
        MockMemoryReader::new(64 * GIB),
        clock,
        resolver,
        fast_timings(),
    )
}

pub fn loader_instance(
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
        recipe_json: None,
        budget_bytes,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    }
}

pub fn test_loader(paths: &Paths, backend: &str) -> Arc<LoaderManager> {
    let fake_loader_bin = find_test_binary("fake_model_loader");
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 50, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];
    LoaderManager::with_deps(ManagerDeps::custom(
        paths.clone(),
        "http://127.0.0.1:1".to_string(),
        backend.to_string(),
        StaticComponentResolver::ok(fake_loader_bin),
        true,
        Arc::new(move || ifaces.clone()),
    ))
}

pub fn duty_manager(
    paths: &Paths,
    site_url: &str,
    clock: &Arc<FakeClock>,
    idle: &Arc<FakeIdle>,
    gpu: &Arc<FakeGpuProbe>,
    sup_view: &Arc<FakeSupervisorView>,
) -> Arc<DonateManager> {
    let mem = MockMemoryReader::new(64 * GIB);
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

pub async fn attach_donate(
    paths: &Paths,
    site_url: &str,
    probe: &MachineProbe,
    supervisor: &Arc<Supervisor>,
) -> (Arc<DonateManager>, Arc<IdleTracker>, Client) {
    let clock = FakeClock::new(50_000, 600, 13);
    let idle_real = IdleTracker::new();
    let idle_fake = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(0));
    let mem = MockMemoryReader::new(64 * GIB);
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

pub async fn start_proxy(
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
    let ctx = with_donate(
        daemon_proxy_context(
            paths.clone(),
            probe,
            "0.6.11".to_string(),
            Arc::clone(supervisor),
            Arc::clone(metrics),
            active_link,
            Arc::clone(idle_real),
        ),
        Arc::clone(donate),
    );
    let proxy_task = tokio::spawn(run_proxy(ctx, shutdown_rx.clone()));
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while !paths.port_file().exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    proxy_task
}

pub fn root_requests(paths: &Paths) -> Vec<[String; 3]> {
    let file = paths.donate_dir().join("root-requests.jsonl");
    fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

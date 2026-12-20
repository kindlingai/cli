use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling_core::proto::{DesiredInstance, DesiredState, InstanceKnobs, SyncResponse};
use reqwest::Client;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[cfg(unix)]
pub mod auth;
#[cfg(unix)]
pub mod bench;
#[cfg(unix)]
pub mod campfire;
pub mod cluster;
pub mod commands;
#[cfg(unix)]
pub mod components;
#[cfg(unix)]
pub mod donate;
#[cfg(unix)]
pub mod downloads;
#[cfg(unix)]
pub mod guard;
pub mod host;
pub mod keys_lan;
pub mod local;
#[cfg(unix)]
pub mod mentat;
pub mod portal;
#[cfg(unix)]
pub mod standalone;
pub mod surface;
pub mod tune;
#[cfg(unix)]
pub mod uninstall;
pub mod validation;
pub mod windows;
pub mod workloads;

// Cargo sets the binary path only for integration tests.
pub fn kindling_bin() -> &'static str {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        std::env::var_os("CARGO_BIN_EXE_kindling")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                let test = std::env::current_exe().expect("locate test executable");
                let profile = test
                    .parent()
                    .and_then(Path::parent)
                    .expect("locate Cargo profile directory");
                profile.join(kindling_local::paths::KINDLING_BIN)
            })
    })
    .to_str()
    .expect("UTF-8 kindling path")
}

/// Creates a fresh state directory for a test.
pub fn temp_state_dir(prefix: &str) -> PathBuf {
    static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("kt-{prefix}-{pid}-{n}"));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

/// Returns an available TCP port on localhost.
pub fn pick_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

/// Builds and caches the fake tesserax executable path.
pub fn fake_tesserax_bin() -> PathBuf {
    static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();
    FAKE_TESSERAX_BIN
        .get_or_init(|| find_test_binary("fake_tesserax"))
        .clone()
}

pub fn find_test_binary(name: &str) -> PathBuf {
    static CACHE: OnceLock<Mutex<HashMap<String, PathBuf>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut cache = cache.lock().unwrap();
    cache
        .entry(name.to_owned())
        .or_insert_with(|| shared_binary(name))
        .clone()
}

// Build once per run before Cargo replaces executable links.
fn shared_binary(name: &str) -> PathBuf {
    use std::io::{Read, Seek, Write};
    let Ok(run) = std::env::var("NEXTEST_RUN_ID") else {
        return build_binary(name);
    };
    let exe = std::env::current_exe().expect("locate test process");
    let stamp = exe.with_file_name(format!("kindling-{name}.json"));
    let mut file = fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(stamp)
        .expect("open fake binary cache");
    file.lock().expect("lock fake binary cache");
    let mut saved = Vec::new();
    file.read_to_end(&mut saved).unwrap();
    if let Ok((id, path)) = serde_json::from_slice::<(String, PathBuf)>(&saved)
        && id == run
        && path.is_file()
    {
        return path;
    }
    let path = build_binary(name);
    file.rewind().unwrap();
    file.set_len(0).unwrap();
    serde_json::to_writer(&mut file, &(run, &path)).unwrap();
    file.flush().unwrap();
    path
}

fn build_binary(name: &str) -> PathBuf {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut cmd = Command::new(&cargo);
    cmd.args(["build", "-p", "kindling-testkit-processes", "--bin"]);
    cmd.args([name, "--offline", "--message-format=json"])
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
            return PathBuf::from(exe);
        }
    }
    panic!("could not locate test binary `{name}` in cargo JSON output");
}

pub struct DaemonProc {
    pub child: Child,
    pub log_path: PathBuf,
    #[cfg(not(unix))]
    pub kill_on_stop: bool,
}

fn spawn_daemon(
    bin: &str,
    state_dir: &Path,
    portal_url: &str,
    tesserax: &Path,
    extra_env: &[(&str, &str)],
    #[cfg(not(unix))] kill_on_stop: bool,
) -> DaemonProc {
    let log_path = state_dir.join("daemon-test.log");
    let log_file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&log_path)
        .expect("open daemon log");
    let stderr_file = log_file.try_clone().expect("clone daemon log");

    let mut cmd = Command::new(bin);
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
    DaemonProc {
        child,
        log_path,
        #[cfg(not(unix))]
        kill_on_stop,
    }
}

impl DaemonProc {
    pub fn read_logs(&self) -> String {
        fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    pub fn stop(&mut self) {
        #[cfg(unix)]
        {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(self.child.id() as i32),
                nix::sys::signal::Signal::SIGTERM,
            );
        }
        #[cfg(not(unix))]
        if self.kill_on_stop {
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

pub fn serve_routes(
    listener: TcpListener,
    routes: BTreeMap<String, Vec<u8>>,
) -> tokio::task::JoinHandle<()> {
    let routes = Arc::new(routes);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let routes = Arc::clone(&routes);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let routes = Arc::clone(&routes);
                    async move {
                        let path = req.uri().path();
                        let resp = match routes.get(path) {
                            Some(body) => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(body.clone())))
                                .unwrap(),
                            None => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::from_static(b"not found")))
                                .unwrap(),
                        };
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    })
}

async fn serve_recipes(
    index: String,
    index_v2: Option<&str>,
    recipe: &str,
    env: &str,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let base = "/main/demo/rtx-5090/1x/exlr8";
    let mut routes = BTreeMap::from([
        ("/main/index.json".into(), index.into_bytes()),
        (format!("{base}/recipe.toml"), recipe.as_bytes().to_vec()),
        (format!("{base}/.env.example"), env.as_bytes().to_vec()),
        (format!("{base}/README.md"), b"# Demo Recipe\n".to_vec()),
    ]);
    if let Some(v2) = index_v2 {
        routes.insert("/main/index.v2.json".into(), v2.as_bytes().to_vec());
    }
    (url, serve_routes(listener, routes))
}

fn recipe_index(arch: Option<&str>, rows: &[&str]) -> String {
    let mut rtx = serde_json::json!({
        "id": "demo-rtx-5090",
        "path": "demo/rtx-5090/1x/exlr8",
        "url": "https://github.com/kindlingai/recipes/tree/main/demo/rtx-5090/1x/exlr8",
        "model": "demo",
        "hardware": "rtx-5090",
        "hardware_name": "RTX 5090",
        "count": 1,
        "variant": "exlr8",
        "status": "stable",
        "kindling": {
            "title": "Demo Model",
            "variant": "EXLR8",
            "tessera": { "backend": "cuda" }
        }
    });
    if let Some(arch) = arch {
        rtx["kindling"]["tessera"]["arch"] = arch.into();
    }
    let mut recipes = vec![rtx];
    for row in rows {
        recipes.push(serde_json::from_str(row).expect("valid recipe fixture"));
    }
    serde_json::json!({
        "version": 1,
        "repo": "kindlingai/recipes",
        "hardware": {
            "rtx-5090": { "name": "RTX 5090", "unit": "GPU", "aliases": ["GeForce RTX 5090"] },
            "mac-mini-m4": { "name": "Mac mini (M4)", "unit": "Mac", "aliases": ["Apple M4"] }
        },
        "recipes": recipes
    })
    .to_string()
}

fn make_recipe(repo_name: &str, model_name: &str, max_model_len: u64) -> String {
    format!(
        r#"name = "{model_name}"
about = "Test recipe for {model_name}"

[weights]
hf = "kindlingai/{repo_name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{model_name}"
max_model_len = {max_model_len}
slots = 2
"#
    )
}

pub fn sample_instance(
    id: &str,
    name: &str,
    start_seq: u64,
    max_model_len: u64,
) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq,
        catalog_id: name.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: make_recipe(name, name, max_model_len),
        budget_bytes: 2 * (1u64 << 30),
        disk_bytes: 1024 * 1024,
        min_tesserax: Some("0.4.21".to_string()),
        knobs: InstanceKnobs {
            max_model_len: Some(max_model_len),
            slots: Some(2),
            served_model_name: Some(name.to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

pub async fn poll_models(
    client: &Client,
    proxy_port: u16,
    ready: impl Fn(&[&str]) -> bool,
    timeout: Duration,
    interval: Duration,
) -> bool {
    let url = format!("http://127.0.0.1:{proxy_port}/v1/models");
    tokio::time::timeout(timeout, async {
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
                if ready(&ids) {
                    return;
                }
            }
            tokio::time::sleep(interval).await;
        }
    })
    .await
    .is_ok()
}

#[derive(Clone)]
pub struct PortalSync {
    pub generation: u64,
    pub desired: DesiredState,
}

impl PortalSync {
    pub fn new(desired: DesiredState) -> Self {
        Self {
            generation: 1,
            desired,
        }
    }

    pub fn update(&mut self, desired: DesiredState) {
        self.generation += 1;
        self.desired = desired;
    }

    pub fn finish_tune(&mut self) {
        self.desired.tune = None;
        self.generation += 1;
    }

    pub fn response(&self, applied: u64, interval_s: u64) -> SyncResponse {
        SyncResponse {
            generation: self.generation,
            interval_s,
            update: None,
            desired: (applied != self.generation).then(|| self.desired.clone()),
            server_time: None,
            ws: false,
        }
    }
}

async fn serve_portal<S: Send + Sync + 'static, F>(
    bind_error: &str,
    upgrades: bool,
    state: &Arc<S>,
    handle: fn(Arc<S>, Request<Incoming>) -> F,
) -> (String, watch::Sender<bool>)
where
    F: Future<Output = Response<Full<Bytes>>> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect(bind_error);
    let url = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::clone(state);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        while let Some(stream) = accept_portal(&listener, &mut shutdown_rx).await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req| {
                    let response = handle(Arc::clone(&state), req);
                    async move { Ok::<_, Infallible>(response.await) }
                });
                let builder = auto::Builder::new(TokioExecutor::new());
                if upgrades {
                    let _ = builder.serve_connection_with_upgrades(io, svc).await;
                } else {
                    let _ = builder.serve_connection(io, svc).await;
                }
            });
        }
    });
    (url, shutdown_tx)
}

async fn accept_portal(
    listener: &TcpListener,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<TcpStream> {
    loop {
        tokio::select! {
          result = listener.accept() => {
              if let Ok((stream, _)) = result {
                  return Some(stream);
              }
          }
          _ = shutdown_rx.changed() => {
              if *shutdown_rx.borrow() {
                  return None;
              }
          }
        }
    }
}

pub mod assets;
pub mod catalog;

pub async fn timed<T>(operation: impl Future<Output = T>) -> (Duration, T) {
    let start = std::time::Instant::now();
    let result = operation.await;
    (start.elapsed(), result)
}
pub async fn read_stream(mut response: reqwest::Response) -> (String, Vec<Duration>) {
    let start = std::time::Instant::now();
    let mut chunks = Vec::new();
    let mut body = String::new();
    while let Some(bytes) = response.chunk().await.expect("sse chunk") {
        if !bytes.is_empty() {
            chunks.push(start.elapsed());
            body.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    (body, chunks)
}

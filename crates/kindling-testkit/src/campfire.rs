use crate::kindling_bin;
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use kindling::gpu::GpuProbe;
use kindling::hw_runner::{
    CampfireHwClient, CycleOutcome, ExecutorKind, HardwareDeviceProfile, HwRunnerArgs, JobOutcome,
    run_native_metal_bundle, run_single_volunteer_cycle,
};
use kindling::pause::{
    ErrorPolicy, MemoryTelemetry, PauseClock, PauseConfig, PauseGate, PauseRule, ProcessChecker,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::fs;
use std::future::Future;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
pub mod volunteer;

static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

pub fn temp_dir(label: &str) -> PathBuf {
    let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-phase6-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

pub struct FakeGpuProbe(Arc<AtomicU8>);

impl GpuProbe for FakeGpuProbe {
    fn utilization<'a>(
        &'a self,
        _backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<u8>> + Send + 'a>> {
        let v = self.0.load(Ordering::SeqCst);
        Box::pin(async move { if v == u8::MAX { None } else { Some(v) } })
    }
}

struct FakeProcChecker(Arc<Mutex<Vec<String>>>);

impl ProcessChecker for FakeProcChecker {
    fn find_running(&self, names: &[String]) -> Option<String> {
        let running = self.0.lock().unwrap();
        for want in names {
            if running.iter().any(|r| r.eq_ignore_ascii_case(want)) {
                return Some(want.clone());
            }
        }
        None
    }
}

struct FakeMemTelemetry;

impl MemoryTelemetry for FakeMemTelemetry {
    fn vram_used_mib(&self, _backend: &str) -> Option<u64> {
        Some(128)
    }

    fn gpu_free_bytes(&self, _backend: &str) -> Option<u64> {
        Some(16 * (1u64 << 30))
    }
}

pub struct FakeClock {
    pub now_ms: Arc<AtomicU64>,
    pub minute: Arc<AtomicU64>,
}

impl PauseClock for FakeClock {
    fn now_unix_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }

    fn local_minute_of_day(&self) -> u16 {
        self.minute.load(Ordering::SeqCst) as u16
    }
}

async fn spawn_mock_http<F>(handler: F) -> (SocketAddr, tokio::task::JoinHandle<()>)
where
    F: Fn(Method, String, Option<String>, Vec<u8>) -> (StatusCode, Value) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let h = Arc::clone(&h);
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let body = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes().to_vec())
                            .unwrap_or_default();
                        let (status, payload) = h(method, path, auth, body);
                        let bytes = Bytes::from(payload.to_string());
                        let resp = Response::builder()
                            .status(status)
                            .header("content-type", "application/json")
                            .body(Full::new(bytes))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    (addr, handle)
}

fn write_mock_metal_bundle(bundle_dir: &Path, script_body: &str) {
    let script_path = bundle_dir.join("tools/scripts/hwtest-run.sh");
    fs::create_dir_all(script_path.parent().unwrap()).unwrap();
    fs::write(&script_path, script_body).unwrap();
    let mut perms = fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).unwrap();
}

#[derive(Default)]
pub struct MockCampfireState {
    pub registered: usize,
    pub claims: usize,
    pub heartbeats: usize,
    pub uploaded_results: Vec<Value>,
    pub releases: Vec<(String, String)>,
}

pub fn pause_gate(
    busy_file: &Path,
    gpu_pct: &Arc<AtomicU8>,
    running_procs: &Arc<Mutex<Vec<String>>>,
    now_ms: &Arc<AtomicU64>,
    minute: &Arc<AtomicU64>,
) -> PauseGate {
    let rules = vec![
        PauseRule::parse(&format!("file:{}", busy_file.display())).unwrap(),
        PauseRule::parse("hours:22:00-06:00").unwrap(),
        PauseRule::parse("gpu:25").unwrap(),
        PauseRule::parse("proc:blender,steam").unwrap(),
    ];

    PauseGate::with_deps(
        rules,
        PauseConfig {
            backend: "cuda".to_string(),
            idle_dwell: Duration::from_secs(30),
            busy_sustain: Duration::from_secs(5),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(2),
        },
        Arc::new(FakeGpuProbe(Arc::clone(gpu_pct))),
        Arc::new(FakeProcChecker(Arc::clone(running_procs))),
        Arc::new(FakeMemTelemetry),
        Arc::new(FakeClock {
            now_ms: Arc::clone(now_ms),
            minute: Arc::clone(minute),
        }),
        Client::builder().no_proxy().build().unwrap(),
    )
}

pub async fn http_gate(mode: &Arc<AtomicU8>) -> (PauseGate, tokio::task::JoinHandle<()>) {
    let mode_srv = Arc::clone(mode);

    let (addr, srv) = spawn_mock_http(move |_method, _path, _auth, _body| {
        match mode_srv.load(Ordering::SeqCst) {
            0 => (StatusCode::OK, json!({ "busy": false })),
            1 => (StatusCode::OK, json!({ "active": 3 })),
            2 => (StatusCode::SERVICE_UNAVAILABLE, json!({ "status": "down" })),
            _ => (StatusCode::OK, json!({ "status": "ok" })),
        }
    })
    .await;

    let url = format!("http://{addr}/health");
    let rules = vec![PauseRule::parse(&format!("http:{url}")).unwrap()];
    let gate = PauseGate::new(
        rules,
        PauseConfig {
            backend: "host".to_string(),
            idle_dwell: Duration::from_secs(0),
            busy_sustain: Duration::from_secs(0),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(2),
        },
    );
    (gate, srv)
}

pub fn recording_encoder(dir: &Path) -> PathBuf {
    let encoder = dir.join("encoder");
    fs::write(
        &encoder,
        r#"#!/bin/sh
printf '%s\n' "$HF_ENDPOINT" "${HF_TOKEN-unset}" "$HF_HOME" "$@"
"#,
    )
    .unwrap();
    fs::set_permissions(&encoder, fs::Permissions::from_mode(0o755)).unwrap();
    encoder
}

pub async fn cached_encoder(root: &Path) -> (tokio::process::Command, tokio::task::JoinHandle<()>) {
    let cached = root.join("components/exlr8enc/old");
    fs::create_dir_all(&cached).unwrap();
    let bin = cached.join("exlr8enc");
    fs::write(&bin, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    let (addr, server) = spawn_mock_http(|_, path, _, _| match path.as_str() {
        "/dl/components/exlr8enc/stable.json" => {
            (StatusCode::OK, json!({"name":"exlr8enc","version":"new"}))
        }
        "/dl/components/exlr8enc/stable.json.sig" => (StatusCode::OK, json!("invalid")),
        _ => (StatusCode::NOT_FOUND, Value::Null),
    })
    .await;
    let mut cmd = tokio::process::Command::new(kindling_bin());
    cmd.args(["campfire", "--backend", "cuda", "--state-dir"])
        .arg(root)
        .env_remove("KINDLING_EXLR8ENC_BIN")
        .env("KINDLING_PORTAL_URL", format!("http://{addr}"))
        .env("CAMPFIRE_KEY", "test")
        .env("HF_ENDPOINT", "http://root:7762/hf");
    (cmd, server)
}

pub fn metal_bundle(bundle_dir: &Path) {
    write_mock_metal_bundle(
        bundle_dir,
        r#"#!/bin/sh
set -eu
echo "running suite $1 with backend=$TESSERA_REQUIRE_GPU"
if [ -n "${CAMPFIRE_KEY:-}" ]; then
  echo "SECRET LEAKED" >&2
  exit 99
fi
printf '{"case":"matmul_f16","outcome":"passed"}\n' > "$TESSERA_CASES_REPORT"
exit 0
"#,
    );
}

pub async fn run_bundle(bundle_dir: &Path, out_dir: &Path, log_path: &Path) -> JobOutcome {
    let mut gate = PauseGate::new(
        Vec::new(),
        PauseConfig {
            backend: "metal".to_string(),
            idle_dwell: Duration::from_secs(0),
            busy_sustain: Duration::from_secs(1),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(2),
        },
    );

    run_native_metal_bundle(
        bundle_dir,
        "tests",
        "native:test",
        out_dir,
        log_path,
        "lease-metal-1",
        None,
        &mut gate,
        Duration::from_millis(100),
        Duration::from_secs(5),
        Duration::from_secs(10),
    )
    .await
    .unwrap()
}

pub fn claim_command(dir: &Path, encoder: &Path, command: Vec<&str>) -> std::process::Command {
    let mut cmd = std::process::Command::new(kindling_bin());
    cmd.args(command)
        .args([
            "--backend",
            "cuda",
            "--url",
            "https://campfire.example/",
            "--job",
            "demo",
            "--cache-gb",
            "7",
            "--shared-hess-cache",
        ])
        .arg(dir.join("shared"))
        .arg("--state-dir")
        .arg(dir)
        .arg("--exlr8enc")
        .arg(encoder)
        .env("CAMPFIRE_KEY", "test")
        .env("HF_ENDPOINT", "http://root:7762/hf/")
        .env("HF_TOKEN", "must-not-reach-mirror");
    cmd
}

pub fn probe_command(dir: &Path, flags: &[&str]) -> std::process::Command {
    let mut cmd = std::process::Command::new(kindling_bin());
    cmd.args(["campfire", "hw", "--probe", "--json"])
        .args(flags)
        .arg("--state-dir")
        .arg(dir)
        .env_remove("CAMPFIRE_KEY")
        .env_remove("EXLR8ENC_KEY");
    cmd
}

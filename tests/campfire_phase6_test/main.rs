#![cfg(unix)]

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use kindling::campfire_cli::{
    UserCredentials, collect_campfire_status, collect_donate_status, configure_local_donate_off,
    configure_local_donate_on, exchange_cli_token, load_credentials_file, save_credentials_file,
};
use kindling::gpu::GpuProbe;
use kindling::hw_runner::{
    CampfireHwClient, CycleOutcome, DockerJobConfig, ExecutorKind, HardwareDeviceProfile,
    HwRunnerArgs, HwTelemetry, JobOutcome, K8sJobConfig, assemble_result_json,
    build_docker_run_args, build_k8s_job_manifest, decode_rocm_kfd_gfx, default_k8s_gpu_resource,
    extract_k8s_result_markers, parse_apple_metal_arch, run_native_metal_bundle,
    run_single_volunteer_cycle,
};
use kindling::local_state::load_local_config;
use kindling::paths::{InstallMode, Paths};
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
use std::process::Command;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-phase6-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

struct FakeGpuProbe(Arc<AtomicU8>);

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

struct FakeClock {
    now_ms: Arc<AtomicU64>,
    minute: Arc<AtomicU64>,
}

impl PauseClock for FakeClock {
    fn now_unix_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }

    fn local_minute_of_day(&self) -> u16 {
        self.minute.load(Ordering::SeqCst) as u16
    }
}

fn kindling_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_kindling"))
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
struct MockCampfireState {
    registered: usize,
    claims: usize,
    heartbeats: usize,
    uploaded_results: Vec<Value>,
    releases: Vec<(String, String)>,
}

mod campfire_test;

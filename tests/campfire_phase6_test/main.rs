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
    build_docker_run_args, build_k8s_job_manifest, decode_kfd_gfx, default_k8s_gpu_resource,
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

fn pause_gate(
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

async fn check_hours(gate: &mut PauseGate, now_ms: &AtomicU64, minute: &AtomicU64) {
    // Cold start 23:30, GPU idle, no files => IDLE.
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);

    // 02:15 falls within the overnight idle window.
    minute.store(2 * 60 + 15, Ordering::SeqCst);
    now_ms.store(15_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);

    // Daytime 12:00 is OUTSIDE 22:00-06:00 => BUSY
    minute.store(12 * 60, Ordering::SeqCst);
    now_ms.store(20_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.holding_pause);
    assert!(ev.reason.contains("hours:"));
}

async fn check_cooldown(gate: &mut PauseGate, now_ms: &AtomicU64, minute: &AtomicU64) {
    // Back inside window: idle_dwell holds pause until 50_000ms.
    minute.store(22 * 60, Ordering::SeqCst);
    now_ms.store(25_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(ev.holding_pause);
    assert!(ev.reason.contains("cooldown"));

    // Still at 45_000ms (20s elapsed < 30s) => still holding
    now_ms.store(45_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.holding_pause);
    assert_eq!(ev.cooldown_remaining_secs, 10);

    // At 55_000ms (30s elapsed >= 30s) => resumed!
    now_ms.store(55_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);
}

async fn check_preemption(gate: &mut PauseGate, now_ms: &AtomicU64, gpu_pct: &AtomicU8) {
    // GPU 25% => BUSY. Also check 5s busy_sustain.
    gpu_pct.store(25, Ordering::SeqCst);
    now_ms.store(60_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("gpu:25%>=25%"));
    assert!(!gate.should_preempt());

    now_ms.store(65_000, Ordering::SeqCst);
    let _ = gate.evaluate().await;
    assert!(gate.should_preempt());
}

async fn check_triggers(
    gate: &mut PauseGate,
    now_ms: &AtomicU64,
    gpu_pct: &AtomicU8,
    busy_file: &Path,
    running_procs: &Mutex<Vec<String>>,
) {
    // File sentinel trigger
    gpu_pct.store(5, Ordering::SeqCst);
    fs::write(busy_file, b"busy").unwrap();
    now_ms.store(100_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("file:"));
    fs::remove_file(busy_file).unwrap();

    // Proc trigger
    running_procs.lock().unwrap().push("blender".to_string());
    now_ms.store(140_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("proc:blender"));
}

async fn http_gate(mode: &Arc<AtomicU8>) -> (PauseGate, tokio::task::JoinHandle<()>) {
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

fn recording_encoder(dir: &Path) -> PathBuf {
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

fn run_claim(dir: &Path, encoder: &Path, command: Vec<&str>) -> String {
    let out = Command::new(kindling_bin())
        .args(command)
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
        .env("HF_TOKEN", "must-not-reach-mirror")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    String::from_utf8(out.stdout).unwrap()
}

fn check_claim(dir: &Path, stdout: &str, watch: bool) {
    let args = stdout.lines().collect::<Vec<_>>();
    assert_eq!(
        &args[..6],
        [
            "http://root:7762/hf",
            "unset",
            "/dev/null",
            "site",
            "--url",
            "https://campfire.example"
        ]
    );
    assert_eq!(args.contains(&"--watch"), watch);
    assert!(args.windows(2).any(|p| p == ["--job", "demo"]));
    assert!(args.windows(2).any(|p| p == ["--cache-gb", "7"]));
    assert!(
        args.windows(2)
            .any(|p| p == ["--shared-hess-cache", dir.join("shared").to_str().unwrap()])
    );
    assert!(!dir.join("campfire/loader").exists());
}

async fn cached_encoder(root: &Path) -> (tokio::process::Command, tokio::task::JoinHandle<()>) {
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

fn offline_probe(dir: &Path) -> Value {
    // Offline --probe --json with no auth env and --no-default-watch
    let out = Command::new(kindling_bin())
        .args([
            "campfire",
            "hw",
            "--probe",
            "--json",
            "--no-default-watch",
            "--state-dir",
            &dir.display().to_string(),
        ])
        .env_remove("CAMPFIRE_KEY")
        .env_remove("EXLR8ENC_KEY")
        .env("KINDLING_CREDENTIALS_FILE", dir.join("missing.json"))
        .output()
        .expect("failed to run kindling campfire hw --probe --json");

    assert!(
        out.status.success(),
        "probe failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid probe JSON: {e}\n{}",
            String::from_utf8_lossy(&out.stdout)
        )
    });
    parsed
}

fn check_probe(parsed: &Value) {
    assert!(
        parsed
            .get("agent_version")
            .and_then(Value::as_str)
            .is_some()
    );
    assert!(parsed.get("executor").and_then(Value::as_str).is_some());
    assert!(
        parsed
            .pointer("/device/class")
            .and_then(Value::as_str)
            .is_some()
    );
    assert!(
        parsed
            .pointer("/device/backend")
            .and_then(Value::as_str)
            .is_some()
    );
    assert!(
        parsed
            .pointer("/device/os")
            .and_then(Value::as_str)
            .is_some()
    );
    assert!(
        parsed
            .pointer("/device/cpu_arch")
            .and_then(Value::as_str)
            .is_some()
    );
    assert_eq!(
        parsed.pointer("/watch/busy").and_then(Value::as_bool),
        Some(false)
    );
}

fn check_busy(dir: &Path, busy_file: &Path) {
    // Offline `--probe --json` with pause file: busy.
    fs::write(busy_file, b"1").unwrap();
    let out_busy = Command::new(kindling_bin())
        .args([
            "campfire",
            "hw",
            "--probe",
            "--json",
            "--pause-on",
            &format!("file:{}", busy_file.display()),
            "--state-dir",
            &dir.display().to_string(),
        ])
        .env_remove("CAMPFIRE_KEY")
        .env_remove("EXLR8ENC_KEY")
        .output()
        .unwrap();
    assert!(out_busy.status.success());
    let parsed_busy: Value = serde_json::from_slice(&out_busy.stdout).unwrap();
    assert_eq!(
        parsed_busy.pointer("/watch/busy").and_then(Value::as_bool),
        Some(true)
    );
}

fn docker_args(lease: u8, backend: &str, gpu: &str, suite: &str, digest: &str) -> Vec<String> {
    build_docker_run_args(&DockerJobConfig {
        container_name: format!("campfire-hw-lease{lease}"),
        backend: backend.to_string(),
        gpu_spec: gpu.to_string(),
        suite: suite.to_string(),
        image_ref: format!("ghcr.io/kindlingai/tessera-hw@sha256:{digest}"),
        out_dir: PathBuf::from("/tmp/hw-out"),
        weights_cache_dir: PathBuf::from("/tmp/hw-cache"),
    })
}

fn check_cuda(cuda_args: &[String]) {
    assert!(cuda_args.windows(2).any(|w| w == ["--gpus", "device=0"]));
    assert!(cuda_args.contains(&"--cap-drop=ALL".to_string()));
    assert!(cuda_args.contains(&"--security-opt=no-new-privileges".to_string()));
    assert!(cuda_args.windows(2).any(|w| w == ["--network", "none"]));
    assert!(!cuda_args.iter().any(|a| a.contains(":/cache:rw")));
}

fn check_rocm(rocm_args: &[String]) {
    assert!(rocm_args.windows(2).any(|w| w == ["--device", "/dev/kfd"]));
    assert!(
        rocm_args
            .windows(2)
            .any(|w| w == ["--device", "/dev/dri/renderD128"])
    );
}

fn check_intel(intel_args: &[String]) {
    assert!(
        intel_args
            .windows(2)
            .any(|w| w == ["--device", "/dev/dri/renderD129"])
    );
    assert!(!intel_args.contains(&"/dev/kfd".to_string()));
    assert!(!intel_args.contains(&"none".to_string()));
    assert!(intel_args.iter().any(|a| a == "/tmp/hw-cache:/cache:rw"));
}

fn gpu_manifest() -> Value {
    build_k8s_job_manifest(&K8sJobConfig {
        job_name: "campfire-hw-abc123".to_string(),
        namespace: "gpu-ci".to_string(),
        backend: "cuda".to_string(),
        suite: "tests".to_string(),
        image_ref: "ghcr.io/kindlingai/tessera-hw@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_string(),
        image_id: "sha256:0123456789abcdef".to_string(),
        node: Some("gpu-worker-01".to_string()),
        gpu_resource: Some("nvidia.com/gpu".to_string()),
        toleration_key: Some("nvidia.com/gpu".to_string()),
        image_pull_secret: Some("ghcr-pull-secret".to_string()),
        cpu_limit: "8".to_string(),
        mem_limit: "24Gi".to_string(),
        active_deadline_secs: 1800,
    })
}

fn check_pod(manifest: &Value) {
    assert_eq!(manifest["apiVersion"], "batch/v1");
    assert_eq!(manifest["kind"], "Job");
    assert_eq!(manifest["metadata"]["name"], "campfire-hw-abc123");
    assert_eq!(manifest["metadata"]["namespace"], "gpu-ci");
    assert_eq!(manifest["spec"]["backoffLimit"], 0);
    assert_eq!(manifest["spec"]["activeDeadlineSeconds"], 1800);

    let pod_spec = &manifest["spec"]["template"]["spec"];
    assert_eq!(pod_spec["restartPolicy"], "Never");
    assert_eq!(pod_spec["automountServiceAccountToken"], false);
    assert_eq!(pod_spec["nodeName"], "gpu-worker-01");
    assert_eq!(pod_spec["imagePullSecrets"][0]["name"], "ghcr-pull-secret");
    assert_eq!(pod_spec["tolerations"][0]["key"], "nvidia.com/gpu");

    let container = &pod_spec["containers"][0];
    assert_eq!(container["name"], "hwtest");
    assert_eq!(container["resources"]["limits"]["nvidia.com/gpu"], "1");
    assert_eq!(container["resources"]["requests"]["nvidia.com/gpu"], "1");
}

fn check_markers() {
    // Verify k8s marker extraction
    let raw =
        "line1\n__HWTEST_RESULT_BEGIN__\n{\"outcome\":\"pass\"}\n__HWTEST_RESULT_END__\nline2\n";
    let (res, clean) = extract_k8s_result_markers(raw);
    assert_eq!(res.as_deref(), Some("{\"outcome\":\"pass\"}"));
    assert_eq!(clean, "line1\nline2");
}

fn check_arch() {
    // Verify hardware arch helpers
    assert_eq!(decode_kfd_gfx(110501), "gfx1151");
    assert_eq!(decode_kfd_gfx(90402), "gfx942");
    assert_eq!(
        parse_apple_metal_arch("\"MetalPluginName\" = \"AGXMetalG16G_B0\"", "Apple M4"),
        "applegpu_g16g"
    );
    assert_eq!(parse_apple_metal_arch("", "Apple M4 Max"), "applegpu_g16c");
}

fn metal_bundle(bundle_dir: &Path) {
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

async fn run_bundle(bundle_dir: &Path, out_dir: &Path, log_path: &Path) -> JobOutcome {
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

fn check_result(outcome: JobOutcome, out_dir: &Path, log_path: &Path) {
    match outcome {
        JobOutcome::Finished {
            exit_code,
            duration_ms,
        } => {
            assert_eq!(exit_code, 0);
            let lease = kindling::hw_runner::HwLease {
                lease_id: "lease-metal-1".to_string(),
                repo: "kindlingai/tessera".to_string(),
                sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
                suite: "tests".to_string(),
                image: None,
                heartbeat_interval_s: None,
                artifact: None,
            };
            let device = HardwareDeviceProfile {
                class: "metal/applegpu_g16c".to_string(),
                backend: "metal".to_string(),
                arch: "applegpu_g16c".to_string(),
                name: "Apple M4 Max".to_string(),
                driver: "15.3".to_string(),
                memory_bytes: 64 * (1u64 << 30),
                os: "macos".to_string(),
                cpu_arch: "aarch64".to_string(),
                gpu_spec: "0".to_string(),
                fingerprint: "fp-test".to_string(),
            };
            let result = assemble_result_json(
                &out_dir.join("result.json"),
                &out_dir.join("cases.jsonl"),
                log_path,
                &lease,
                "native:test",
                &device,
                exit_code,
                duration_ms,
            );
            assert_eq!(result["protocol"], 1);
            assert_eq!(result["outcome"], "pass");
            assert_eq!(result["cases"][0]["case"], "matmul_f16");
            assert!(
                result["log_tail"]
                    .as_str()
                    .unwrap()
                    .contains("running suite tests with backend=metal")
            );
        }
        other => panic!("expected Finished, got {other:?}"),
    }
}

mod campfire_test;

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
    configure_local_donate_on, exchange_cli_token_for_campfire_key, load_credentials_file,
    save_credentials_file,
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

#[tokio::test]
async fn pause_gate_rules_hours_midnight_wrap_gpu_file_proc_and_idle_dwell() {
    let dir = temp_dir("pause-rules");
    let busy_file = dir.join("busy.flag");

    let gpu_pct = Arc::new(AtomicU8::new(10));
    let running_procs = Arc::new(Mutex::new(Vec::<String>::new()));
    let now_ms = Arc::new(AtomicU64::new(10_000));
    let minute = Arc::new(AtomicU64::new(23 * 60 + 30)); // 23:30

    let rules = vec![
        PauseRule::parse(&format!("file:{}", busy_file.display())).unwrap(),
        PauseRule::parse("hours:22:00-06:00").unwrap(),
        PauseRule::parse("gpu:25").unwrap(),
        PauseRule::parse("proc:blender,steam").unwrap(),
    ];

    let mut gate = PauseGate::with_deps(
        rules,
        PauseConfig {
            backend: "cuda".to_string(),
            idle_dwell: Duration::from_secs(30),
            busy_sustain: Duration::from_secs(5),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(2),
        },
        Arc::new(FakeGpuProbe(Arc::clone(&gpu_pct))),
        Arc::new(FakeProcChecker(Arc::clone(&running_procs))),
        Arc::new(FakeMemTelemetry),
        Arc::new(FakeClock {
            now_ms: Arc::clone(&now_ms),
            minute: Arc::clone(&minute),
        }),
        Client::builder().no_proxy().build().unwrap(),
    );

    // 1. Cold start inside 22:00-06:00 (23:30), GPU 10% < 25%, no busy file, no proc => IDLE
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);

    // 2. Midnight wrap check: 02:15 is still INSIDE 22:00-06:00 => IDLE
    minute.store(2 * 60 + 15, Ordering::SeqCst);
    now_ms.store(15_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);

    // 3. Daytime 12:00 is OUTSIDE 22:00-06:00 => BUSY
    minute.store(12 * 60, Ordering::SeqCst);
    now_ms.store(20_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.holding_pause);
    assert!(ev.reason.contains("hours:"));

    // Return inside window at 22:00; idle_dwell (30s) must keep holding_pause = true until 50_000ms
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

    // 4. GPU threshold trigger: 25% >= 25% => BUSY; also check busy_sustain preemption timer (5s)
    gpu_pct.store(25, Ordering::SeqCst);
    now_ms.store(60_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("gpu:25%>=25%"));
    assert!(!gate.should_preempt());

    now_ms.store(65_000, Ordering::SeqCst);
    let _ = gate.evaluate().await;
    assert!(gate.should_preempt());

    // 5. File sentinel trigger
    gpu_pct.store(5, Ordering::SeqCst);
    fs::write(&busy_file, b"busy").unwrap();
    now_ms.store(100_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("file:"));
    fs::remove_file(&busy_file).unwrap();

    // 6. Proc trigger
    running_procs.lock().unwrap().push("blender".to_string());
    now_ms.store(140_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("proc:blender"));

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pause_gate_http_rule_detects_active_load_and_200_responses() {
    let mode = Arc::new(AtomicU8::new(0));
    let mode_srv = Arc::clone(&mode);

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
    let mut gate = PauseGate::new(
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

    // mode 0: {"busy": false} -> IDLE
    assert!(!gate.evaluate().await.raw_busy);

    // mode 1: {"active": 3} -> BUSY
    mode.store(1, Ordering::SeqCst);
    assert!(gate.evaluate().await.raw_busy);

    // mode 2: 503 -> IDLE
    mode.store(2, Ordering::SeqCst);
    assert!(!gate.evaluate().await.raw_busy);

    // mode 3: generic 200 {"status": "ok"} -> BUSY
    mode.store(3, Ordering::SeqCst);
    assert!(gate.evaluate().await.raw_busy);

    srv.abort();
}

#[test]
fn campfire_watch_and_one_shot_keep_claims_direct_and_mirror_token_free() {
    let dir = temp_dir("campfire-mirror");
    let encoder = dir.join("encoder");
    fs::write(
        &encoder,
        r#"#!/bin/sh
printf '%s\n' "$HF_ENDPOINT" "${HF_TOKEN-unset}" "$HF_HOME" "$@"
"#,
    )
    .unwrap();
    fs::set_permissions(&encoder, fs::Permissions::from_mode(0o755)).unwrap();
    for (command, watch) in [
        (vec!["campfire"], true),
        (vec!["campfire", "encode"], false),
    ] {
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
            .arg(&dir)
            .arg("--exlr8enc")
            .arg(&encoder)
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
        let stdout = String::from_utf8(out.stdout).unwrap();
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
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn campfire_cached_encoder_cannot_bypass_invalid_stable_signature() {
    let root = temp_dir("campfire-channel");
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
        .arg(&root)
        .env_remove("KINDLING_EXLR8ENC_BIN")
        .env("KINDLING_PORTAL_URL", format!("http://{addr}"))
        .env("CAMPFIRE_KEY", "test")
        .env("HF_ENDPOINT", "http://root:7762/hf");
    let out = cmd.output().await.unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("invalid component"));
    assert!(
        cmd.args(["--encoder-version", "old"])
            .status()
            .await
            .unwrap()
            .success()
    );
    server.abort();
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn campfire_hw_probe_json_runs_offline_without_auth() {
    let dir = temp_dir("hw-probe");
    let busy_file = dir.join("pause.flag");

    // 1. Offline --probe --json with no auth env and --no-default-watch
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

    // 2. Offline --probe --json with an active file pause rule -> busy == true
    fs::write(&busy_file, b"1").unwrap();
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

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn docker_arg_builder_covers_cuda_rocm_intel_and_network_suites() {
    let base_out = PathBuf::from("/tmp/hw-out");
    let base_cache = PathBuf::from("/tmp/hw-cache");

    // CUDA
    let cuda_args = build_docker_run_args(&DockerJobConfig {
        container_name: "campfire-hw-lease1".to_string(),
        backend: "cuda".to_string(),
        gpu_spec: "0".to_string(),
        suite: "tests".to_string(),
        image_ref: "ghcr.io/kindlingai/tessera-hw@sha256:aaa".to_string(),
        out_dir: base_out.clone(),
        weights_cache_dir: base_cache.clone(),
    });
    assert!(cuda_args.windows(2).any(|w| w == ["--gpus", "device=0"]));
    assert!(cuda_args.contains(&"--cap-drop=ALL".to_string()));
    assert!(cuda_args.contains(&"--security-opt=no-new-privileges".to_string()));
    assert!(cuda_args.windows(2).any(|w| w == ["--network", "none"]));
    assert!(!cuda_args.iter().any(|a| a.contains(":/cache:rw")));

    // ROCm
    let rocm_args = build_docker_run_args(&DockerJobConfig {
        container_name: "campfire-hw-lease2".to_string(),
        backend: "rocm".to_string(),
        gpu_spec: "renderD128".to_string(),
        suite: "tests".to_string(),
        image_ref: "ghcr.io/kindlingai/tessera-hw@sha256:bbb".to_string(),
        out_dir: base_out.clone(),
        weights_cache_dir: base_cache.clone(),
    });
    assert!(rocm_args.windows(2).any(|w| w == ["--device", "/dev/kfd"]));
    assert!(
        rocm_args
            .windows(2)
            .any(|w| w == ["--device", "/dev/dri/renderD128"])
    );

    // Intel + golden suite (needs network + weights cache mount)
    let intel_args = build_docker_run_args(&DockerJobConfig {
        container_name: "campfire-hw-lease3".to_string(),
        backend: "intel".to_string(),
        gpu_spec: "renderD129".to_string(),
        suite: "golden".to_string(),
        image_ref: "ghcr.io/kindlingai/tessera-hw@sha256:ccc".to_string(),
        out_dir: base_out,
        weights_cache_dir: base_cache,
    });
    assert!(
        intel_args
            .windows(2)
            .any(|w| w == ["--device", "/dev/dri/renderD129"])
    );
    assert!(!intel_args.contains(&"/dev/kfd".to_string()));
    assert!(!intel_args.contains(&"none".to_string()));
    assert!(intel_args.iter().any(|a| a == "/tmp/hw-cache:/cache:rw"));
}

#[test]
fn k8s_batch_v1_job_manifest_builder_covers_gpu_resources_node_and_secrets() {
    assert_eq!(default_k8s_gpu_resource("cuda"), Some("nvidia.com/gpu"));
    assert_eq!(default_k8s_gpu_resource("rocm"), Some("amd.com/gpu"));
    assert_eq!(default_k8s_gpu_resource("intel"), Some("gpu.intel.com/xe"));

    let manifest = build_k8s_job_manifest(&K8sJobConfig {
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
    });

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

    // Verify k8s marker extraction
    let raw =
        "line1\n__HWTEST_RESULT_BEGIN__\n{\"outcome\":\"pass\"}\n__HWTEST_RESULT_END__\nline2\n";
    let (res, clean) = extract_k8s_result_markers(raw);
    assert_eq!(res.as_deref(), Some("{\"outcome\":\"pass\"}"));
    assert_eq!(clean, "line1\nline2");

    // Verify hardware arch helpers
    assert_eq!(decode_rocm_kfd_gfx(110501), "gfx1151");
    assert_eq!(decode_rocm_kfd_gfx(90402), "gfx942");
    assert_eq!(
        parse_apple_metal_arch("\"MetalPluginName\" = \"AGXMetalG16G_B0\"", "Apple M4"),
        "applegpu_g16g"
    );
    assert_eq!(parse_apple_metal_arch("", "Apple M4 Max"), "applegpu_g16c");
}

fn write_mock_metal_bundle(bundle_dir: &Path, script_body: &str) {
    let script_path = bundle_dir.join("tools/scripts/hwtest-run.sh");
    fs::create_dir_all(script_path.parent().unwrap()).unwrap();
    fs::write(&script_path, script_body).unwrap();
    let mut perms = fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).unwrap();
}

#[tokio::test]
async fn native_metal_runner_executes_mock_script_and_assembles_result() {
    let dir = temp_dir("metal-runner");
    let bundle_dir = dir.join("bundle");
    let out_dir = dir.join("out");
    let log_path = dir.join("job.log");

    write_mock_metal_bundle(
        &bundle_dir,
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

    let outcome = run_native_metal_bundle(
        &bundle_dir,
        "tests",
        "native:test",
        &out_dir,
        &log_path,
        "lease-metal-1",
        None,
        &mut gate,
        Duration::from_millis(100),
        Duration::from_secs(5),
        Duration::from_secs(10),
    )
    .await
    .unwrap();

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
                &log_path,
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

    let _ = fs::remove_dir_all(&dir);
}

#[derive(Default)]
struct MockCampfireState {
    registered: usize,
    claims: usize,
    heartbeats: usize,
    uploaded_results: Vec<Value>,
    releases: Vec<(String, String)>,
}

#[tokio::test]
async fn volunteer_loop_claim_heartbeat_execute_complete_and_preempt_release() {
    let dir = temp_dir("volunteer-loop");
    let fast_bundle = dir.join("fast-bundle");
    let slow_bundle = dir.join("slow-bundle");
    let busy_file = dir.join("owner.busy");

    // Fast script runs ~1.4s so at least 1 heartbeat (interval 1s) fires before completion.
    write_mock_metal_bundle(
        &fast_bundle,
        r#"#!/bin/sh
echo "starting fast hw test"
sleep 1.4
printf '{"case":"rope_kernel","outcome":"passed"}\n' > "$TESSERA_CASES_REPORT"
exit 0
"#,
    );

    // Slow script sleeps 30s until preempted by owner busy file.
    write_mock_metal_bundle(
        &slow_bundle,
        r#"#!/bin/sh
echo "starting slow hw test"
sleep 30
exit 0
"#,
    );

    let state = Arc::new(Mutex::new(MockCampfireState::default()));
    let state_srv = Arc::clone(&state);
    let fast_path = fast_bundle.clone();
    let slow_path = slow_bundle.clone();

    let (addr, srv) = spawn_mock_http(move |method, path, auth, body| {
        assert_eq!(auth.as_deref(), Some("Bearer eq_test_key"));
        let mut st = state_srv.lock().unwrap();
        match (method, path.as_str()) {
            (Method::POST, "/api/v1/hw/devices") => {
                st.registered += 1;
                (
                    StatusCode::OK,
                    json!({ "device_id": "dev-42", "class": "metal/applegpu_g16c" }),
                )
            }
            (Method::POST, p) if p.ends_with("/ping") => (StatusCode::OK, json!({ "ok": true })),
            (Method::POST, "/api/v1/hw/claims") => {
                st.claims += 1;
                let (lease_id, bundle) = if st.claims == 1 {
                    ("lease-complete-1", fast_path.clone())
                } else {
                    ("lease-preempt-2", slow_path.clone())
                };
                (
                    StatusCode::OK,
                    json!({
                        "lease": {
                            "lease_id": lease_id,
                            "repo": "kindlingai/tessera",
                            "sha": "0123456789abcdef0123456789abcdef01234567",
                            "suite": "tests",
                            "heartbeat_interval_s": 1,
                            "artifact": {
                                "kind": "local",
                                "local_bundle_dir": bundle
                            }
                        }
                    }),
                )
            }
            (Method::POST, p) if p.ends_with("/heartbeat") => {
                st.heartbeats += 1;
                (StatusCode::OK, json!({ "status": "claimed" }))
            }
            (Method::PUT, p) if p.ends_with("/result") => {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                st.uploaded_results.push(parsed);
                (StatusCode::OK, json!({ "verdict": "pass" }))
            }
            (Method::DELETE, p) if p.starts_with("/api/v1/hw/claims/") => {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let reason = parsed["reason"].as_str().unwrap_or("").to_string();
                let detail = parsed["detail"].as_str().unwrap_or("").to_string();
                st.releases.push((reason, detail));
                (StatusCode::OK, json!({ "released": true }))
            }
            _ => (StatusCode::NOT_FOUND, json!({ "error": "not found" })),
        }
    })
    .await;

    let base_url = format!("http://{addr}");
    let client = Client::builder().no_proxy().build().unwrap();
    let hw_client = CampfireHwClient::new(base_url, "eq_test_key".to_string(), client);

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
        fingerprint: "fp-loop".to_string(),
    };

    let (device_id, _) = hw_client
        .register_device(
            &device,
            "idle",
            "",
            &HwTelemetry {
                gpu_util_pct: Some(2),
                vram_used_mib: Some(128),
            },
        )
        .await
        .unwrap();
    assert_eq!(device_id, "dev-42");

    let args = HwRunnerArgs {
        poll_secs: 1,
        heartbeat_secs: 1,
        busy_sustain_secs: 1,
        pause_idle_secs: 0,
        job_timeout_secs: 30,
        ..HwRunnerArgs::default()
    };

    let rules = vec![PauseRule::parse(&format!("file:{}", busy_file.display())).unwrap()];
    let mut gate = PauseGate::new(
        rules,
        PauseConfig {
            backend: "metal".to_string(),
            idle_dwell: Duration::from_secs(0),
            busy_sustain: Duration::from_secs(1),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(2),
        },
    );

    let work_root = dir.join("work");
    let cache_dir = dir.join("cache");
    fs::create_dir_all(&work_root).unwrap();
    fs::create_dir_all(&cache_dir).unwrap();

    // Cycle 1: claim -> heartbeat -> execute -> complete & upload result
    let c1 = run_single_volunteer_cycle(
        &device_id,
        &["tests".to_string()],
        ExecutorKind::Metal,
        &device,
        &args,
        &hw_client,
        &mut gate,
        &work_root,
        &cache_dir,
    )
    .await
    .unwrap();
    assert!(matches!(
        c1,
        CycleOutcome::Executed(JobOutcome::Finished { exit_code: 0, .. })
    ));

    {
        let st = state.lock().unwrap();
        assert_eq!(st.registered, 1);
        assert_eq!(st.claims, 1);
        assert!(st.heartbeats >= 1, "expected at least 1 heartbeat");
        assert_eq!(st.uploaded_results.len(), 1);
        assert_eq!(st.uploaded_results[0]["outcome"], "pass");
        assert_eq!(st.uploaded_results[0]["protocol"], 1);
        assert!(st.releases.is_empty());
    }

    // Cycle 2: claim slow script, then trigger owner busy file mid-job -> preempt & release!
    let busy_trigger = busy_file.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let _ = fs::write(&busy_trigger, b"owner workload started");
    });

    let started = Instant::now();
    let c2 = run_single_volunteer_cycle(
        &device_id,
        &["tests".to_string()],
        ExecutorKind::Metal,
        &device,
        &args,
        &hw_client,
        &mut gate,
        &work_root,
        &cache_dir,
    )
    .await
    .unwrap();
    let elapsed = started.elapsed();

    assert!(
        matches!(c2, CycleOutcome::Executed(JobOutcome::Preempted { .. })),
        "expected Preempted, got {c2:?}"
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "preemption took too long ({elapsed:?}), child was not stopped cleanly"
    );

    {
        let st = state.lock().unwrap();
        assert_eq!(st.claims, 2);
        assert_eq!(
            st.uploaded_results.len(),
            1,
            "preempted job must not upload result"
        );
        assert_eq!(st.releases.len(), 1);
        assert_eq!(st.releases[0].0, "preempted_by_owner");
    }

    srv.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn campfire_cli_key_exchange_donate_config_and_status() {
    let dir = temp_dir("campfire-cli");
    let paths = Paths::with_root(dir.join("state"), InstallMode::User);
    paths.ensure_layout().unwrap();

    let (addr, srv) = spawn_mock_http(|method, path, auth, _body| match (method, path.as_str()) {
        (Method::POST, "/api/cli/key") => {
            if auth.as_deref() == Some("Bearer kdu_test_user_token") {
                (
                    StatusCode::OK,
                    json!({ "key": "eq_minted_key_999", "prefix": "eq_minted_", "handle": "alice" }),
                )
            } else {
                (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
            }
        }
        (Method::GET, "/api/me") => {
            if auth.as_deref() == Some("Bearer eq_minted_key_999") {
                (
                    StatusCode::OK,
                    json!({ "id": 7, "login": "alice", "role": "contributor" }),
                )
            } else {
                (StatusCode::UNAUTHORIZED, json!(null))
            }
        }
        (Method::GET, "/api/community") => (
            StatusCode::OK,
            json!({ "contributors": [{ "login": "alice", "pieces": 42 }] }),
        ),
        (Method::GET, "/api/v1/hw/me/runners") => (
            StatusCode::OK,
            json!([{ "id": "dev-1", "class": "metal/applegpu_g16c" }]),
        ),
        _ => (StatusCode::NOT_FOUND, json!({ "error": "not found" })),
    })
    .await;

    let base_url = format!("http://{addr}");
    let client = Client::builder().no_proxy().build().unwrap();

    // 1. Direct kdu_* exchange helper
    let exchanged = exchange_cli_token_for_campfire_key(&client, &base_url, "kdu_test_user_token")
        .await
        .unwrap();
    assert_eq!(exchanged.key, "eq_minted_key_999");
    assert_eq!(exchanged.handle.as_deref(), Some("alice"));

    // 2. Persist credentials.json round-trip
    let cred_path = dir.join("credentials.json");
    save_credentials_file(
        &cred_path,
        &UserCredentials {
            token: Some("kdu_test_user_token".to_string()),
            campfire_key: Some(exchanged.key.clone()),
            campfire_handle: exchanged.handle.clone(),
            ..UserCredentials::default()
        },
    )
    .unwrap();
    let loaded = load_credentials_file(&cred_path).unwrap().unwrap();
    assert_eq!(loaded.campfire_key.as_deref(), Some("eq_minted_key_999"));

    // 3. Standalone donate on -> local.toml -> status -> off
    let key_file = dir.join("campfire.key");
    fs::write(&key_file, "eq_minted_key_999\n").unwrap();

    let (view_on, warn) = configure_local_donate_on(
        &paths,
        75,
        Some("22:00-06:00"),
        30,
        Some(&base_url),
        Some(&key_file),
    )
    .await
    .unwrap();
    assert!(warn.is_none());
    assert!(view_on.enabled);
    assert_eq!(view_on.pct, Some(75));
    assert_eq!(view_on.hours.as_deref(), Some("22:00-06:00"));
    assert_eq!(view_on.cache_gb, Some(30));
    assert!(view_on.key_cached);

    // Verify local.toml compiles into DesiredState.donate
    let local_cfg = load_local_config(&paths).unwrap().unwrap();
    let desired = local_cfg.to_desired_state(64 * (1u64 << 30), true);
    let desired_donate = desired
        .donate
        .expect("local.toml should populate DesiredDonate");
    assert_eq!(desired_donate.pct, 75);
    assert_eq!(desired_donate.cache_gb, 30);
    assert_eq!(desired_donate.hours.unwrap().start_min, 22 * 60);

    // 4. Campfire status report against mock API
    let status = collect_campfire_status(&paths, Some(&base_url), Some(&key_file))
        .await
        .unwrap();
    assert!(status.authenticated);
    assert_eq!(status.handle.as_deref(), Some("alice"));
    assert_eq!(status.uploaded_pieces, Some(42));
    assert_eq!(status.registered_hw_runners, 1);
    assert!(status.donate.enabled);

    // 5. Donate off
    let view_off = configure_local_donate_off(&paths).await.unwrap();
    assert!(!view_off.enabled);
    let status_after = collect_donate_status(&paths).await.unwrap();
    assert!(!status_after.enabled);

    srv.abort();
    let _ = fs::remove_dir_all(&dir);
}

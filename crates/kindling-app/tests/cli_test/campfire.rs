use kindling::campfire_cli::{
    UserCredentials, collect_campfire_status, configure_local_donate_on, exchange_cli_token,
    load_credentials_file, save_credentials_file,
};
use kindling::hw_runner::{
    CampfireHwClient, CycleOutcome, DockerJobConfig, HardwareDeviceProfile, HwTelemetry,
    JobOutcome, K8sJobConfig, assemble_result_json, build_docker_run_args, build_k8s_job_manifest,
    decode_kfd_gfx, extract_k8s_result_markers, parse_apple_metal_arch,
};
use kindling::local_state::load_local_config;
use kindling::paths::Paths;
use kindling::pause::PauseGate;
pub(crate) use kindling_testkit::campfire::*;
use kindling_testkit::kindling_bin;
use reqwest::Client;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::Duration;
pub async fn check_hours(gate: &mut PauseGate, now_ms: &AtomicU64, minute: &AtomicU64) {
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

pub async fn check_cooldown(gate: &mut PauseGate, now_ms: &AtomicU64, minute: &AtomicU64) {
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

pub async fn check_preemption(gate: &mut PauseGate, now_ms: &AtomicU64, gpu_pct: &AtomicU8) {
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

pub async fn check_triggers(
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

pub fn run_claim(dir: &Path, encoder: &Path, command: Vec<&str>) -> String {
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

pub fn check_claim(dir: &Path, stdout: &str, watch: bool) {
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

pub fn offline_probe(dir: &Path) -> Value {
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

pub fn check_probe(parsed: &Value) {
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

pub fn check_busy(dir: &Path, busy_file: &Path) {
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

pub fn docker_args(lease: u8, backend: &str, gpu: &str, suite: &str, digest: &str) -> Vec<String> {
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

pub fn check_cuda(cuda_args: &[String]) {
    assert!(cuda_args.windows(2).any(|w| w == ["--gpus", "device=0"]));
    assert!(cuda_args.contains(&"--cap-drop=ALL".to_string()));
    assert!(cuda_args.contains(&"--security-opt=no-new-privileges".to_string()));
    assert!(cuda_args.windows(2).any(|w| w == ["--network", "none"]));
    assert!(!cuda_args.iter().any(|a| a.contains(":/cache:rw")));
}

pub fn check_rocm(rocm_args: &[String]) {
    assert!(rocm_args.windows(2).any(|w| w == ["--device", "/dev/kfd"]));
    assert!(
        rocm_args
            .windows(2)
            .any(|w| w == ["--device", "/dev/dri/renderD128"])
    );
}

pub fn check_intel(intel_args: &[String]) {
    assert!(
        intel_args
            .windows(2)
            .any(|w| w == ["--device", "/dev/dri/renderD129"])
    );
    assert!(!intel_args.contains(&"/dev/kfd".to_string()));
    assert!(!intel_args.contains(&"none".to_string()));
    assert!(intel_args.iter().any(|a| a == "/tmp/hw-cache:/cache:rw"));
}

pub fn gpu_manifest() -> Value {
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

pub fn check_pod(manifest: &Value) {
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

pub fn check_markers() {
    // Verify k8s marker extraction
    let raw =
        "line1\n__HWTEST_RESULT_BEGIN__\n{\"outcome\":\"pass\"}\n__HWTEST_RESULT_END__\nline2\n";
    let (res, clean) = extract_k8s_result_markers(raw);
    assert_eq!(res.as_deref(), Some("{\"outcome\":\"pass\"}"));
    assert_eq!(clean, "line1\nline2");
}

pub fn check_arch() {
    // Verify hardware arch helpers
    assert_eq!(decode_kfd_gfx(110501), "gfx1151");
    assert_eq!(decode_kfd_gfx(90402), "gfx942");
    assert_eq!(
        parse_apple_metal_arch("\"MetalPluginName\" = \"AGXMetalG16G_B0\"", "Apple M4"),
        "applegpu_g16g"
    );
    assert_eq!(parse_apple_metal_arch("", "Apple M4 Max"), "applegpu_g16c");
}

pub fn check_result(outcome: JobOutcome, out_dir: &Path, log_path: &Path) {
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

pub(crate) mod volunteer;

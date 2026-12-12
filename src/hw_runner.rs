use crate::campfire_cli::resolve_campfire_key;
use crate::donate::campfire_url as default_campfire_url;
use crate::gpu::utilization as sample_gpu_utilization;
use crate::machine::{detect_backend_native, get_hostname, host_available_bytes};
use crate::paths::{Paths, write_atomic};
use crate::pause::{
    ErrorPolicy, PauseConfig, PauseEvaluation, PauseGate, PauseRule, sample_vram_used_mib_sync,
};
use crate::supervisor::terminate_child_with_grace;
use crate::{DAEMON_VERSION, PROTOCOL_VERSION};
use anyhow::{Context, Result, anyhow, bail};
use flate2::read::GzDecoder;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tar::Archive;
use tokio::process::Command;

pub const ALLOWED_SUITES: &[&str] = &[
    "tests", "probe", "cases", "hw", "golden", "smoke", "flagship",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutorKind {
    Docker,
    Metal,
    K8s,
}

impl ExecutorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Docker => "docker",
            Self::Metal => "metal",
            Self::K8s => "k8s",
        }
    }

    /// Wire value sent in `POST /api/v1/hw/claims`: k8s runs OCI images like docker,
    /// and macOS Metal uses the native executor lane on Campfire.
    pub fn claim_wire_str(self) -> &'static str {
        match self {
            Self::Docker | Self::K8s => "docker",
            Self::Metal => "native",
        }
    }

    pub fn parse(raw: &str) -> Result<Option<Self>> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(None),
            "docker" => Ok(Some(Self::Docker)),
            "metal" | "native" => Ok(Some(Self::Metal)),
            "k8s" | "kubernetes" => Ok(Some(Self::K8s)),
            other => {
                bail!("unsupported --executor `{other}` (expected auto, docker, metal, or k8s)")
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct HwRunnerArgs {
    pub probe: bool,
    pub json: bool,
    pub watch: bool,
    pub once: bool,
    pub executor: String,
    pub backend: String,
    pub gpu: Option<String>,
    pub suites: String,
    pub pause_on: Vec<String>,
    pub pause_idle_secs: u64,
    pub busy_sustain_secs: u64,
    pub poll_secs: u64,
    pub heartbeat_secs: u64,
    pub job_timeout_secs: u64,
    pub on_error: String,
    pub no_default_watch: bool,
    pub url: Option<String>,
    pub key_file: Option<PathBuf>,
    pub cache_dir: Option<PathBuf>,
    pub k8s_namespace: Option<String>,
    pub k8s_node: Option<String>,
    pub k8s_gpu_resource: Option<String>,
    pub k8s_image_pull_secret: Option<String>,
    pub k8s_toleration_key: Option<String>,
    pub k8s_cpu_limit: String,
    pub k8s_mem_limit: String,
}

impl Default for HwRunnerArgs {
    fn default() -> Self {
        Self {
            probe: false,
            json: false,
            watch: false,
            once: false,
            executor: "auto".to_string(),
            backend: "auto".to_string(),
            gpu: None,
            suites: "tests".to_string(),
            pause_on: Vec::new(),
            pause_idle_secs: 60,
            busy_sustain_secs: 5,
            poll_secs: 5,
            heartbeat_secs: 60,
            job_timeout_secs: 1800,
            on_error: "pause".to_string(),
            no_default_watch: false,
            url: None,
            key_file: None,
            cache_dir: None,
            k8s_namespace: None,
            k8s_node: None,
            k8s_gpu_resource: None,
            k8s_image_pull_secret: None,
            k8s_toleration_key: None,
            k8s_cpu_limit: "8".to_string(),
            k8s_mem_limit: "24Gi".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HardwareDeviceProfile {
    pub class: String,
    pub backend: String,
    pub arch: String,
    pub name: String,
    pub driver: String,
    pub memory_bytes: u64,
    pub os: String,
    pub cpu_arch: String,
    pub gpu_spec: String,
    pub fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HwTelemetry {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vram_used_mib: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HwProbeReport {
    pub agent_version: String,
    pub executor: String,
    pub available_executors: Vec<String>,
    pub device: HardwareDeviceProfile,
    pub telemetry: HwTelemetry,
    pub watch: HwWatchSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HwWatchSummary {
    pub busy: bool,
    pub reason: String,
    pub targets: Vec<crate::pause::RuleEvaluation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseArtifact {
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub digest: Option<String>,
    #[serde(default)]
    pub archive_url: Option<String>,
    #[serde(default)]
    pub archive_sha256: Option<String>,
    #[serde(default)]
    pub source_url: Option<String>,
    #[serde(default)]
    pub source_sha256: Option<String>,
    /// Local path override for native Metal bundle execution (used by tests/offline runs).
    #[serde(default)]
    pub local_bundle_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HwLease {
    #[serde(alias = "id")]
    pub lease_id: String,
    #[serde(default = "default_tessera_repo")]
    pub repo: String,
    pub sha: String,
    pub suite: String,
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub heartbeat_interval_s: Option<u64>,
    #[serde(default)]
    pub artifact: Option<LeaseArtifact>,
}

fn default_tessera_repo() -> String {
    "kindlingai/tessera".to_string()
}

#[derive(Debug, Clone)]
pub struct DockerJobConfig {
    pub container_name: String,
    pub backend: String,
    pub gpu_spec: String,
    pub suite: String,
    pub image_ref: String,
    pub out_dir: PathBuf,
    pub weights_cache_dir: PathBuf,
}

#[derive(Debug, Clone)]
pub struct K8sJobConfig {
    pub job_name: String,
    pub namespace: String,
    pub backend: String,
    pub suite: String,
    pub image_ref: String,
    pub image_id: String,
    pub node: Option<String>,
    pub gpu_resource: Option<String>,
    pub toleration_key: Option<String>,
    pub image_pull_secret: Option<String>,
    pub cpu_limit: String,
    pub mem_limit: String,
    pub active_deadline_secs: u64,
}

pub fn default_k8s_gpu_resource(backend: &str) -> Option<&'static str> {
    match backend {
        "cuda" => Some("nvidia.com/gpu"),
        "rocm" => Some("amd.com/gpu"),
        "intel" => Some("gpu.intel.com/xe"),
        _ => None,
    }
}

pub fn suite_needs_network(suite: &str) -> bool {
    matches!(suite, "golden" | "smoke" | "flagship")
}

pub fn validate_suites_csv(csv: &str) -> Result<Vec<String>> {
    let suites: Vec<String> = csv
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if suites.is_empty() {
        bail!("--suites must contain at least one suite");
    }
    for s in &suites {
        if !ALLOWED_SUITES.contains(&s.as_str()) {
            bail!(
                "unsupported suite `{s}` in --suites (allowed: {})",
                ALLOWED_SUITES.join(",")
            );
        }
    }
    Ok(suites)
}

pub fn validate_oci_digest(digest: &str) -> Result<&str> {
    let Some(hex) = digest.strip_prefix("sha256:") else {
        bail!("invalid OCI digest format `{digest}` (expected sha256:<64 hex>)");
    };
    if hex.len() != 64 || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        bail!("invalid OCI digest `{digest}` (expected 64 lowercase hex characters)");
    }
    Ok(hex)
}

pub fn validate_commit_sha(sha: &str) -> Result<()> {
    if sha.len() != 40 || !sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        bail!("invalid commit sha `{sha}` (expected 40 lowercase hex characters)");
    }
    Ok(())
}

/// Pure Docker `docker run` argument builder for CUDA, ROCm, and Intel backends.
pub fn build_docker_run_args(cfg: &DockerJobConfig) -> Vec<String> {
    let mut args = vec![
        "run".to_string(),
        "--rm".to_string(),
        "--init".to_string(),
        "--name".to_string(),
        cfg.container_name.clone(),
        "--pids-limit".to_string(),
        "512".to_string(),
    ];

    if !suite_needs_network(&cfg.suite) {
        args.push("--network".to_string());
        args.push("none".to_string());
    }

    match cfg.backend.as_str() {
        "cuda" => {
            args.push("--cap-drop=ALL".to_string());
            args.push("--security-opt=no-new-privileges".to_string());
            args.push("--gpus".to_string());
            args.push(format!("device={}", cfg.gpu_spec));
        }
        "rocm" => {
            args.push("--device".to_string());
            args.push("/dev/kfd".to_string());
            args.push("--device".to_string());
            args.push(format!("/dev/dri/{}", cfg.gpu_spec));
        }
        "intel" => {
            args.push("--device".to_string());
            args.push(format!("/dev/dri/{}", cfg.gpu_spec));
        }
        _ => {}
    }

    if suite_needs_network(&cfg.suite) {
        args.push("-v".to_string());
        args.push(format!("{}:/cache:rw", cfg.weights_cache_dir.display()));
    }

    args.push("-v".to_string());
    args.push(format!("{}:/out:rw", cfg.out_dir.display()));
    args.push("-e".to_string());
    args.push(format!("TESSERA_REQUIRE_GPU={}", cfg.backend));
    args.push("-e".to_string());
    args.push("TESSERA_CASES_REPORT=/out/cases.jsonl".to_string());
    args.push(cfg.image_ref.clone());
    args.push(cfg.suite.clone());
    args
}

/// Pure Kubernetes `batch/v1` `Job` manifest generator.
pub fn build_k8s_job_manifest(cfg: &K8sJobConfig) -> Value {
    let mut requests = Map::new();
    requests.insert("cpu".to_string(), json!("2"));
    requests.insert("memory".to_string(), json!("4Gi"));

    let mut limits = Map::new();
    limits.insert("cpu".to_string(), json!(cfg.cpu_limit));
    limits.insert("memory".to_string(), json!(cfg.mem_limit));

    if let Some(ref gpu_res) = cfg.gpu_resource
        && !gpu_res.trim().is_empty()
    {
        requests.insert(gpu_res.clone(), json!("1"));
        limits.insert(gpu_res.clone(), json!("1"));
    }

    let mut pod_spec = Map::new();
    pod_spec.insert("restartPolicy".to_string(), json!("Never"));
    pod_spec.insert("automountServiceAccountToken".to_string(), json!(false));
    if let Some(ref node) = cfg.node
        && !node.trim().is_empty()
    {
        pod_spec.insert("nodeName".to_string(), json!(node));
    }
    if let Some(ref tol_key) = cfg.toleration_key
        && !tol_key.trim().is_empty()
    {
        pod_spec.insert(
            "tolerations".to_string(),
            json!([{
                "key": tol_key,
                "operator": "Exists",
                "effect": "NoSchedule"
            }]),
        );
    }
    if let Some(ref secret) = cfg.image_pull_secret
        && !secret.trim().is_empty()
    {
        pod_spec.insert("imagePullSecrets".to_string(), json!([{ "name": secret }]));
    }

    pod_spec.insert(
        "containers".to_string(),
        json!([{
            "name": "hwtest",
            "image": cfg.image_ref,
            "imagePullPolicy": "IfNotPresent",
            "command": [
                "/bin/sh",
                "-c",
                "/usr/local/bin/tessera-hwtest \"$1\"; rc=$?; printf \"\\n__HWTEST_RESULT_BEGIN__\\n\"; cat /out/result.json 2>/dev/null || true; printf \"\\n__HWTEST_RESULT_END__\\n\"; exit $rc",
                "--",
                cfg.suite
            ],
            "env": [
                { "name": "TESSERA_REQUIRE_GPU", "value": cfg.backend },
                { "name": "TESSERA_CASES_REPORT", "value": "/out/cases.jsonl" },
                { "name": "HWTEST_IMAGE", "value": cfg.image_id },
                { "name": "TERN_TSP", "value": "0" }
            ],
            "resources": {
                "requests": Value::Object(requests),
                "limits": Value::Object(limits)
            },
            "volumeMounts": [
                { "name": "out", "mountPath": "/out" }
            ]
        }]),
    );
    pod_spec.insert(
        "volumes".to_string(),
        json!([{ "name": "out", "emptyDir": {} }]),
    );

    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": cfg.job_name,
            "namespace": cfg.namespace,
            "labels": {
                "app.kubernetes.io/name": "campfire-hw-job",
                "campfire.kindlingai.dev/backend": cfg.backend
            }
        },
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": cfg.active_deadline_secs,
            "ttlSecondsAfterFinished": 300,
            "template": {
                "metadata": {
                    "labels": {
                        "app.kubernetes.io/name": "campfire-hw-job",
                        "campfire.kindlingai.dev/backend": cfg.backend
                    }
                },
                "spec": Value::Object(pod_spec)
            }
        }
    })
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn command_in_path(name: &str) -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return true;
        }
    }
    false
}

pub fn detect_available_executors(os: &str, backend: &str) -> Vec<ExecutorKind> {
    let mut out = Vec::new();
    if os == "macos" || backend == "metal" {
        out.push(ExecutorKind::Metal);
    }
    if command_in_path("docker") {
        out.push(ExecutorKind::Docker);
    }
    if command_in_path("kubectl") {
        out.push(ExecutorKind::K8s);
    }
    out
}

pub fn resolve_executor(
    requested: &str,
    os: &str,
    backend: &str,
    available: &[ExecutorKind],
) -> Result<ExecutorKind> {
    if let Some(explicit) = ExecutorKind::parse(requested)? {
        return Ok(explicit);
    }
    if os == "macos" || backend == "metal" {
        return Ok(ExecutorKind::Metal);
    }
    if available.contains(&ExecutorKind::Docker) {
        return Ok(ExecutorKind::Docker);
    }
    if available.contains(&ExecutorKind::K8s) {
        return Ok(ExecutorKind::K8s);
    }
    Ok(ExecutorKind::Docker)
}

pub fn intel_pci_product_name(pci_id: &str) -> Option<&'static str> {
    match pci_id.trim().to_ascii_lowercase().as_str() {
        "0xe223" => Some("Intel(R) Arc(TM) Pro B70 Graphics"),
        "0xe222" => Some("Intel(R) Arc(TM) Pro B60 Graphics"),
        "0xe221" => Some("Intel(R) Arc(TM) Pro B50 Graphics"),
        "0xe20b" => Some("Intel(R) Arc(TM) B580 Graphics"),
        "0xe20c" => Some("Intel(R) Arc(TM) B570 Graphics"),
        "0x56a0" => Some("Intel(R) Arc(TM) A770 Graphics"),
        "0x56a1" => Some("Intel(R) Arc(TM) A750 Graphics"),
        "0x56a5" => Some("Intel(R) Arc(TM) A580 Graphics"),
        "0x56a6" => Some("Intel(R) Arc(TM) A380 Graphics"),
        _ => None,
    }
}

pub fn parse_apple_metal_arch(ioreg_out: &str, model_name: &str) -> String {
    // 1. Concrete variant from MetalPluginName (e.g. AGXMetalG16G_B0 -> applegpu_g16g)
    if let Some(plugin) = extract_ioreg_string(ioreg_out, "MetalPluginName")
        && let Some(arch) = extract_agx_concrete_token(&plugin)
    {
        return arch;
    }

    // 2. GPUConfigurationVariable gpu_gen + gpu_var
    if let Some(line) = ioreg_out
        .lines()
        .find(|l| l.contains("\"GPUConfigurationVariable\""))
        && let (Some(gpu_gen), Some(var)) = (
            extract_cfg_num(line, "\"gpu_gen\"="),
            extract_cfg_char(line, "\"gpu_var\"=\""),
        )
        && matches!(var, 'g' | 's' | 'c' | 'd' | 'p')
    {
        return format!("applegpu_g{gpu_gen}{var}");
    }

    // 3. Fallback from Apple M1..M6 model string
    if let Some(arch) = map_apple_model_to_arch(model_name) {
        return arch;
    }

    // 4. Fallback: any G<num><letter> token in MetalPluginName
    if let Some(plugin) = extract_ioreg_string(ioreg_out, "MetalPluginName")
        && let Some(arch) = extract_agx_any_token(&plugin)
    {
        return arch;
    }

    "apple_unknown".to_string()
}

fn extract_ioreg_string(text: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\" = \"");
    let pos = text.find(&needle)?;
    let rest = &text[pos + needle.len()..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

fn extract_agx_concrete_token(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'G' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 && j < bytes.len() {
                let v = (bytes[j] as char).to_ascii_lowercase();
                if matches!(v, 'g' | 's' | 'c' | 'd' | 'p') {
                    return Some(format!("applegpu_{}", s[i..=j].to_ascii_lowercase()));
                }
            }
        }
    }
    None
}

fn extract_agx_any_token(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'G' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 && j < bytes.len() && bytes[j].is_ascii_alphabetic() {
                return Some(format!("applegpu_{}", s[i..=j].to_ascii_lowercase()));
            }
        }
    }
    None
}

fn extract_cfg_num(line: &str, prefix: &str) -> Option<String> {
    let pos = line.find(prefix)?;
    let rest = &line[pos + prefix.len()..];
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        None
    } else {
        Some(digits)
    }
}

fn extract_cfg_char(line: &str, prefix: &str) -> Option<char> {
    let pos = line.find(prefix)?;
    let rest = &line[pos + prefix.len()..];
    rest.chars().next().map(|c| c.to_ascii_lowercase())
}

fn map_apple_model_to_arch(model: &str) -> Option<String> {
    let gpu_gen = if model.contains("M1") {
        "13"
    } else if model.contains("M2") {
        "14"
    } else if model.contains("M3") {
        "15"
    } else if model.contains("M4") {
        "16"
    } else if model.contains("M5") {
        "17"
    } else if model.contains("M6") {
        "18"
    } else {
        return None;
    };
    let var = if model.contains("Ultra") {
        'd'
    } else if model.contains("Max") {
        'c'
    } else if model.contains("Pro") {
        's'
    } else {
        'g'
    };
    Some(format!("applegpu_g{gpu_gen}{var}"))
}

pub fn decode_rocm_kfd_gfx(gfx_num: u64) -> String {
    let maj = gfx_num / 10000;
    let min = (gfx_num / 100) % 100;
    let stp = gfx_num % 100;
    format!("gfx{maj}{min:x}{stp:x}")
}

fn run_sync_stdout(prog: &str, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new(prog)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8(out.stdout).ok()
}

pub fn detect_hardware_profile(
    backend_override: &str,
    gpu_override: Option<&str>,
) -> Result<HardwareDeviceProfile> {
    let os = match std::env::consts::OS {
        "macos" => "macos",
        "linux" => "linux",
        other => other,
    }
    .to_string();
    let cpu_arch = match std::env::consts::ARCH {
        "aarch64" => "aarch64",
        "x86_64" => "x86_64",
        other => other,
    }
    .to_string();

    let backend = match backend_override.trim().to_ascii_lowercase().as_str() {
        "auto" => {
            let native = detect_backend_native();
            if native == "host" {
                "host".to_string()
            } else {
                native.to_string()
            }
        }
        b @ ("cuda" | "rocm" | "intel" | "metal" | "host") => b.to_string(),
        other => {
            bail!("unsupported --backend `{other}` (expected auto, cuda, rocm, intel, or metal)")
        }
    };

    let gpu_spec = gpu_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| match backend.as_str() {
            "rocm" => "renderD128".to_string(),
            _ => "0".to_string(),
        });

    let (arch, name, driver, memory_bytes, raw_id) = match backend.as_str() {
        "metal" => detect_metal_hw(),
        "cuda" => detect_cuda_hw(&gpu_spec),
        "rocm" => detect_rocm_hw(&gpu_spec),
        "intel" => detect_intel_hw(&gpu_spec),
        _ => (
            cpu_arch.clone(),
            format!("CPU ({cpu_arch})"),
            os.clone(),
            host_available_bytes(),
            get_hostname(),
        ),
    };

    let class = format!("{backend}/{arch}");
    let fingerprint = sha256_hex(format!("{raw_id}:{backend}:{gpu_spec}").as_bytes());

    Ok(HardwareDeviceProfile {
        class,
        backend,
        arch,
        name,
        driver,
        memory_bytes,
        os,
        cpu_arch,
        gpu_spec,
        fingerprint,
    })
}

fn detect_metal_hw() -> (String, String, String, u64, String) {
    let io_out = run_sync_stdout(
        "/usr/sbin/ioreg",
        &["-r", "-d", "1", "-w", "0", "-c", "IOAccelerator"],
    )
    .unwrap_or_default();
    let name =
        extract_ioreg_string(&io_out, "model").unwrap_or_else(|| "Apple Silicon GPU".to_string());
    let arch = parse_apple_metal_arch(&io_out, &name);
    let driver = run_sync_stdout("sw_vers", &["-productVersion"])
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string());
    let memory_bytes = run_sync_stdout("sysctl", &["-n", "hw.memsize"])
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or_else(host_available_bytes);
    let raw_id = run_sync_stdout("/usr/sbin/ioreg", &["-rd1", "-c", "IOPlatformExpertDevice"])
        .and_then(|s| extract_ioreg_string(&s, "IOPlatformUUID"))
        .unwrap_or_else(get_hostname);
    (arch, name, driver, memory_bytes, raw_id)
}

fn detect_cuda_hw(gpu_spec: &str) -> (String, String, String, u64, String) {
    let out = run_sync_stdout(
        "nvidia-smi",
        &[
            "-i",
            gpu_spec,
            "--query-gpu=uuid,name,driver_version,memory.total,compute_cap",
            "--format=csv,noheader,nounits",
        ],
    );
    if let Some(line) = out.as_deref().and_then(|s| s.lines().next()) {
        let cols: Vec<&str> = line.split(',').map(str::trim).collect();
        if cols.len() >= 5 {
            let uuid = cols[0].to_string();
            let name = cols[1].to_string();
            let driver = cols[2].to_string();
            let mem_bytes = cols[3]
                .parse::<u64>()
                .map(|mib| mib * 1024 * 1024)
                .unwrap_or(0);
            let cc_clean: String = cols[4].chars().filter(|c| c.is_ascii_digit()).collect();
            let arch = if cc_clean.is_empty() {
                "sm_unknown".to_string()
            } else {
                format!("sm_{cc_clean}")
            };
            return (arch, name, driver, mem_bytes, uuid);
        }
    }
    (
        "sm_unknown".to_string(),
        "NVIDIA CUDA GPU".to_string(),
        "unknown".to_string(),
        0,
        format!("{}-{gpu_spec}", get_hostname()),
    )
}

fn detect_rocm_hw(gpu_spec: &str) -> (String, String, String, u64, String) {
    let dev_dir = PathBuf::from("/sys/class/drm")
        .join(gpu_spec)
        .join("device");
    let mut arch = fs::read_to_string(dev_dir.join("gfx_version"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_default();

    if arch.is_empty()
        && let Ok(entries) = fs::read_dir("/sys/class/kfd/kfd/topology/nodes")
    {
        let want_minor = gpu_spec.strip_prefix("renderD");
        for entry in entries.flatten() {
            let Ok(props) = fs::read_to_string(entry.path().join("properties")) else {
                continue;
            };
            let mut gfx_num: Option<u64> = None;
            let mut drm_min: Option<String> = None;
            for line in props.lines() {
                let mut parts = line.split_whitespace();
                match (parts.next(), parts.next()) {
                    (Some("gfx_target_version"), Some(v)) => gfx_num = v.parse::<u64>().ok(),
                    (Some("drm_render_minor"), Some(v)) => drm_min = Some(v.to_string()),
                    _ => {}
                }
            }
            if let Some(num) = gfx_num
                && num > 0
            {
                let decoded = decode_rocm_kfd_gfx(num);
                if want_minor.is_some() && drm_min.as_deref() == want_minor {
                    arch = decoded;
                    break;
                }
                if arch.is_empty() {
                    arch = decoded;
                }
            }
        }
    }

    if arch.is_empty() {
        arch = "gfx_unknown".to_string();
    }

    let name = fs::read_to_string(dev_dir.join("product_name"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("AMD ROCm ({arch})"));
    let driver = fs::read_to_string("/sys/module/amdgpu/version")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| run_sync_stdout("uname", &["-r"]).map(|s| s.trim().to_string()))
        .unwrap_or_else(|| "unknown".to_string());
    let mut mem_bytes = fs::read_to_string(dev_dir.join("mem_info_vram_total"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let sys_mem = host_available_bytes();
    if mem_bytes < 4 * (1u64 << 30) && sys_mem > mem_bytes {
        mem_bytes = sys_mem;
    }
    let raw_id = fs::read_to_string(dev_dir.join("unique_id"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{}-{gpu_spec}", get_hostname()));

    (arch, name, driver, mem_bytes, raw_id)
}

fn detect_intel_hw(gpu_spec: &str) -> (String, String, String, u64, String) {
    let render_node = if gpu_spec.starts_with("renderD") {
        gpu_spec.to_string()
    } else {
        let idx = gpu_spec.parse::<usize>().unwrap_or(0);
        let mut nodes = Vec::new();
        if let Ok(entries) = fs::read_dir("/sys/class/drm") {
            for entry in entries.flatten() {
                let n = entry.file_name().to_string_lossy().to_string();
                if n.starts_with("renderD") {
                    let vpath = entry.path().join("device/vendor");
                    if fs::read_to_string(vpath)
                        .ok()
                        .is_some_and(|v| v.trim().eq_ignore_ascii_case("0x8086"))
                    {
                        nodes.push(n);
                    }
                }
            }
        }
        nodes.sort();
        nodes
            .get(idx)
            .cloned()
            .unwrap_or_else(|| "renderD128".to_string())
    };

    let dev_dir = PathBuf::from("/sys/class/drm")
        .join(&render_node)
        .join("device");
    let pci_id = fs::read_to_string(dev_dir.join("device"))
        .ok()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "intel_unknown".to_string());
    let name = intel_pci_product_name(&pci_id)
        .map(str::to_string)
        .unwrap_or_else(|| format!("Intel GPU ({pci_id})"));
    let driver = run_sync_stdout("uname", &["-r"])
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let mem_bytes = fs::read_to_string(dev_dir.join("mem_info_vram_total"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&b| b > 0)
        .unwrap_or_else(host_available_bytes);
    let raw_id = format!("{}-{render_node}", get_hostname());

    (pci_id, name, driver, mem_bytes, raw_id)
}

pub fn build_pause_rules(args: &HwRunnerArgs, backend: &str) -> Result<Vec<PauseRule>> {
    if !args.pause_on.is_empty() {
        return PauseGate::parse_specs(&args.pause_on);
    }
    if args.no_default_watch {
        return Ok(Vec::new());
    }
    let defaults = if backend == "metal" {
        vec!["gpu:25".to_string(), "gpu-mem-free:4".to_string()]
    } else if matches!(backend, "cuda" | "rocm" | "intel") {
        vec!["gpu:25".to_string(), "vram-used:1024".to_string()]
    } else {
        Vec::new()
    };
    PauseGate::parse_specs(&defaults)
}

pub async fn probe_hardware_offline(args: &HwRunnerArgs) -> Result<HwProbeReport> {
    let device = detect_hardware_profile(&args.backend, args.gpu.as_deref())?;
    let available = detect_available_executors(&device.os, &device.backend);
    let executor = resolve_executor(&args.executor, &device.os, &device.backend, &available)?;
    let on_error = ErrorPolicy::parse(&args.on_error)?;
    let rules = build_pause_rules(args, &device.backend)?;

    let mut gate = PauseGate::new(
        rules,
        PauseConfig {
            backend: device.backend.clone(),
            idle_dwell: Duration::from_secs(args.pause_idle_secs),
            busy_sustain: Duration::from_secs(args.busy_sustain_secs),
            on_error,
            start_paused: false,
            probe_timeout: Duration::from_secs(3),
        },
    );

    let eval = gate.evaluate().await;
    let gpu_util_pct = match eval.gpu_util_pct {
        Some(v) => Some(v),
        None => sample_gpu_utilization(&device.backend).await,
    };
    let vram_used_mib = eval
        .vram_used_mib
        .or_else(|| sample_vram_used_mib_sync(&device.backend));

    Ok(HwProbeReport {
        agent_version: DAEMON_VERSION.to_string(),
        executor: executor.as_str().to_string(),
        available_executors: available.iter().map(|e| e.as_str().to_string()).collect(),
        device,
        telemetry: HwTelemetry {
            gpu_util_pct,
            vram_used_mib,
        },
        watch: HwWatchSummary {
            busy: eval.holding_pause,
            reason: eval.reason,
            targets: eval.targets,
        },
    })
}

pub fn format_probe_report(report: &HwProbeReport) -> String {
    let mut lines = Vec::new();
    lines.push(format!(
        "Hardware class: {} ({})",
        report.device.class, report.device.name
    ));
    lines.push(format!(
        "Platform: {} / {} (driver: {})",
        report.device.os, report.device.cpu_arch, report.device.driver
    ));
    lines.push(format!(
        "Memory: {:.2} GiB",
        report.device.memory_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
    ));
    lines.push(format!(
        "Executor: {} (available: {})",
        report.executor,
        if report.available_executors.is_empty() {
            "none".to_string()
        } else {
            report.available_executors.join(", ")
        }
    ));
    if let Some(u) = report.telemetry.gpu_util_pct {
        lines.push(format!("GPU utilization: {u}%"));
    }
    if let Some(m) = report.telemetry.vram_used_mib {
        lines.push(format!("VRAM used: {m} MiB"));
    }
    lines.push(format!(
        "Pause gate: {}{}",
        if report.watch.busy { "BUSY" } else { "IDLE" },
        if report.watch.reason.is_empty() {
            String::new()
        } else {
            format!(" ({})", report.watch.reason)
        }
    ));
    lines.join("\n")
}

#[derive(Debug, Clone)]
pub struct CampfireHwClient {
    base_url: String,
    api_key: String,
    client: Client,
}

impl CampfireHwClient {
    pub fn new(base_url: String, api_key: String, client: Client) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            client,
        }
    }

    pub async fn register_device(
        &self,
        device: &HardwareDeviceProfile,
        runner_status: &str,
        watcher_reason: &str,
        telemetry: &HwTelemetry,
    ) -> Result<(String, String)> {
        let mut body = json!({
            "fingerprint": device.fingerprint,
            "backend": device.backend,
            "arch": device.arch,
            "name": device.name,
            "driver": device.driver,
            "memory_bytes": device.memory_bytes,
            "os": device.os,
            "cpu_arch": device.cpu_arch,
            "agent_version": DAEMON_VERSION,
            "runner_status": runner_status,
            "watcher_reason": watcher_reason,
        });
        if let Some(obj) = body.as_object_mut() {
            if let Some(u) = telemetry.gpu_util_pct {
                obj.insert("gpu_util_pct".to_string(), json!(u));
            }
            if let Some(m) = telemetry.vram_used_mib {
                obj.insert("vram_used_mib".to_string(), json!(m));
            }
        }
        let url = format!("{}/api/v1/hw/devices", self.base_url);
        let resp = self
            .client
            .post(&url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .with_context(|| format!("POST {url} failed"))?;
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap_or_default();
        if status == 426 {
            bail!("protocol upgrade required (HTTP 426): {}", text.trim());
        }
        if !(200..300).contains(&status) {
            bail!(
                "device registration failed (HTTP {status}): {}",
                text.trim()
            );
        }
        let val: Value = serde_json::from_str(&text)
            .with_context(|| format!("invalid JSON from {url}: {}", text.trim()))?;
        let device_id = val
            .get("device_id")
            .or_else(|| val.get("id"))
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("device registration response missing device_id"))?
            .to_string();
        let class = val
            .get("class")
            .and_then(Value::as_str)
            .unwrap_or(&device.class)
            .to_string();
        Ok((device_id, class))
    }

    pub async fn send_ping(
        &self,
        device_id: &str,
        runner_status: &str,
        watcher_reason: &str,
        telemetry: &HwTelemetry,
    ) -> Result<()> {
        let mut body = json!({
            "runner_status": runner_status,
            "watcher_reason": watcher_reason,
            "agent_version": DAEMON_VERSION,
        });
        if let Some(obj) = body.as_object_mut() {
            if let Some(u) = telemetry.gpu_util_pct {
                obj.insert("gpu_util_pct".to_string(), json!(u));
            }
            if let Some(m) = telemetry.vram_used_mib {
                obj.insert("vram_used_mib".to_string(), json!(m));
            }
        }
        let url = format!("{}/api/v1/hw/devices/{device_id}/ping", self.base_url);
        let _ = self
            .client
            .post(&url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await;
        Ok(())
    }

    pub async fn claim_unit(
        &self,
        device_id: &str,
        suites: &[String],
        executor: ExecutorKind,
        request_id: &str,
    ) -> Result<(Option<HwLease>, Option<u64>)> {
        let url = format!("{}/api/v1/hw/claims", self.base_url);
        let body = json!({
            "device_id": device_id,
            "suites": suites,
            "executor": executor.claim_wire_str(),
            "request_id": request_id,
        });
        let resp = self
            .client
            .post(&url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .with_context(|| format!("POST {url} failed"))?;
        let status = resp.status().as_u16();
        if status == 204 {
            return Ok((None, Some(60)));
        }
        let text = resp.text().await.unwrap_or_default();
        if status == 426 {
            bail!("protocol upgrade required (HTTP 426): {}", text.trim());
        }
        if !(200..300).contains(&status) {
            bail!("claim request failed (HTTP {status}): {}", text.trim());
        }
        let val: Value = serde_json::from_str(&text)
            .with_context(|| format!("invalid JSON from {url}: {}", text.trim()))?;
        let retry_after = val.get("retry_after_s").and_then(Value::as_u64);
        let lease_val = val.get("lease").cloned().unwrap_or(Value::Null);
        if lease_val.is_null() {
            return Ok((None, retry_after));
        }
        let lease: HwLease =
            serde_json::from_value(lease_val).context("failed to parse claimed lease payload")?;
        Ok((Some(lease), retry_after))
    }

    pub async fn send_heartbeat(&self, lease_id: &str, telemetry: &HwTelemetry) -> String {
        let mut body = json!({ "runner_status": "running" });
        if let Some(obj) = body.as_object_mut() {
            if let Some(u) = telemetry.gpu_util_pct {
                obj.insert("gpu_util_pct".to_string(), json!(u));
            }
            if let Some(m) = telemetry.vram_used_mib {
                obj.insert("vram_used_mib".to_string(), json!(m));
            }
        }
        let url = format!("{}/api/v1/hw/claims/{lease_id}/heartbeat", self.base_url);
        match self
            .client
            .post(&url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
        {
            Ok(resp) => {
                let code = resp.status().as_u16();
                if (200..300).contains(&code) {
                    resp.json::<Value>()
                        .await
                        .ok()
                        .and_then(|v| v.get("status").and_then(Value::as_str).map(str::to_string))
                        .unwrap_or_else(|| "claimed".to_string())
                } else if matches!(code, 404 | 409 | 410) {
                    "cancelled".to_string()
                } else {
                    "error".to_string()
                }
            }
            Err(_) => "error".to_string(),
        }
    }

    pub async fn release_lease(&self, lease_id: &str, reason: &str, detail: &str) -> Result<()> {
        let url = format!("{}/api/v1/hw/claims/{lease_id}", self.base_url);
        let _ = self
            .client
            .delete(&url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(&self.api_key)
            .json(&json!({ "reason": reason, "detail": detail }))
            .send()
            .await;
        Ok(())
    }

    pub async fn upload_result(&self, lease_id: &str, result_json: &Value) -> Result<()> {
        let url = format!("{}/api/v1/hw/claims/{lease_id}/result", self.base_url);
        for attempt in 1..=3 {
            let resp = self
                .client
                .put(&url)
                .header("X-Protocol-Version", PROTOCOL_VERSION)
                .bearer_auth(&self.api_key)
                .json(result_json)
                .send()
                .await;
            match resp {
                Ok(r) if r.status().is_success() => return Ok(()),
                Ok(r) if r.status().is_client_error() => {
                    let code = r.status().as_u16();
                    let body = r.text().await.unwrap_or_default();
                    bail!(
                        "result upload rejected for lease {lease_id} (HTTP {code}): {}",
                        body.trim()
                    );
                }
                Ok(_) | Err(_) if attempt < 3 => {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                Ok(r) => {
                    bail!(
                        "result upload failed for lease {lease_id} (HTTP {})",
                        r.status().as_u16()
                    );
                }
                Err(err) => {
                    return Err(err)
                        .with_context(|| format!("result upload failed for lease {lease_id}"));
                }
            }
        }
        Ok(())
    }
}

pub fn extract_k8s_result_markers(raw_logs: &str) -> (Option<String>, String) {
    let mut in_result = false;
    let mut result_lines = Vec::new();
    let mut clean_lines = Vec::new();
    for line in raw_logs.lines() {
        if line.contains("__HWTEST_RESULT_BEGIN__") {
            in_result = true;
            continue;
        }
        if line.contains("__HWTEST_RESULT_END__") {
            in_result = false;
            continue;
        }
        if in_result {
            result_lines.push(line);
        } else {
            clean_lines.push(line);
        }
    }
    let extracted = if result_lines.is_empty() {
        None
    } else {
        Some(result_lines.join("\n"))
    };
    (extracted, clean_lines.join("\n"))
}

#[allow(clippy::too_many_arguments)]
pub fn assemble_result_json(
    existing_result_path: &Path,
    cases_jsonl_path: &Path,
    log_path: &Path,
    lease: &HwLease,
    image_id: &str,
    device: &HardwareDeviceProfile,
    exit_code: i32,
    duration_ms: u64,
) -> Value {
    let log_tail = fs::read_to_string(log_path)
        .ok()
        .map(|s| truncate_tail(&s, 32_000))
        .unwrap_or_default();

    if let Ok(raw) = fs::read_to_string(existing_result_path)
        && let Ok(mut parsed) = serde_json::from_str::<Value>(&raw)
        && let Some(obj) = parsed.as_object_mut()
    {
        obj.insert("protocol".to_string(), json!(1));
        obj.insert(
            "run".to_string(),
            json!({ "repo": lease.repo, "sha": lease.sha, "image": image_id }),
        );
        obj.insert("suite".to_string(), json!(lease.suite));
        obj.insert(
            "device".to_string(),
            json!({
                "backend": device.backend,
                "arch": device.arch,
                "name": device.name,
                "driver": device.driver,
                "memory_bytes": device.memory_bytes,
                "os": device.os,
                "cpu_arch": device.cpu_arch,
            }),
        );
        obj.insert("agent".to_string(), json!(DAEMON_VERSION));
        if !obj.contains_key("duration_ms") {
            obj.insert("duration_ms".to_string(), json!(duration_ms));
        }
        if !obj.contains_key("exit_code") {
            obj.insert("exit_code".to_string(), json!(exit_code));
        }
        let tail = obj
            .get("log_tail")
            .and_then(Value::as_str)
            .map(|s| truncate_tail(s, 32_768))
            .unwrap_or(log_tail);
        obj.insert("log_tail".to_string(), json!(tail));
        return parsed;
    }

    let mut cases = Vec::new();
    let mut any_case_failed = false;
    if let Ok(raw_cases) = fs::read_to_string(cases_jsonl_path) {
        for line in raw_cases.lines() {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(line) {
                if val
                    .get("outcome")
                    .and_then(Value::as_str)
                    .is_some_and(|o| o == "failed" || o == "pick_failed")
                {
                    any_case_failed = true;
                }
                cases.push(val);
            }
        }
    }

    let outcome = if exit_code != 0 || any_case_failed {
        "fail"
    } else {
        "pass"
    };

    json!({
        "protocol": 1,
        "run": {
            "repo": lease.repo,
            "sha": lease.sha,
            "image": image_id
        },
        "suite": lease.suite,
        "device": {
            "backend": device.backend,
            "arch": device.arch,
            "name": device.name,
            "driver": device.driver,
            "memory_bytes": device.memory_bytes,
            "os": device.os,
            "cpu_arch": device.cpu_arch
        },
        "agent": DAEMON_VERSION,
        "duration_ms": duration_ms,
        "exit_code": exit_code,
        "outcome": outcome,
        "tests": [{
            "id": format!("native::{}", lease.suite),
            "outcome": outcome,
            "ms": duration_ms
        }],
        "cases": cases,
        "log_tail": log_tail
    })
}

fn truncate_tail(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut start = s.len() - max_bytes;
    while !s.is_char_boundary(start) && start < s.len() {
        start += 1;
    }
    s[start..].to_string()
}

fn sanitize_name_token(raw: &str, max_len: usize) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .take(max_len)
        .collect();
    let trimmed = cleaned.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "job".to_string()
    } else {
        trimmed
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobOutcome {
    Finished { exit_code: i32, duration_ms: u64 },
    Preempted { reason: String },
    Cancelled { detail: String },
    Timeout { detail: String },
    ImagePullFailed { detail: String },
}

/// Runs a native Metal test script or bundle inside an isolated temporary workdir,
/// monitoring heartbeats, timeout, and cooperative pause-gate preemption.
#[allow(clippy::too_many_arguments)]
pub async fn run_native_metal_bundle(
    bundle_dir: &Path,
    suite: &str,
    image_id: &str,
    out_dir: &Path,
    log_path: &Path,
    lease_id: &str,
    hw_client: Option<&CampfireHwClient>,
    gate: &mut PauseGate,
    poll_interval: Duration,
    heartbeat_interval: Duration,
    job_timeout: Duration,
) -> Result<JobOutcome> {
    let entrypoint = {
        let primary = bundle_dir.join("tools/scripts/hwtest-run.sh");
        let alt = bundle_dir.join("run.sh");
        if primary.is_file() {
            primary
        } else if alt.is_file() {
            alt
        } else {
            bail!(
                "native bundle {} missing tools/scripts/hwtest-run.sh or run.sh",
                bundle_dir.display()
            );
        }
    };

    fs::create_dir_all(out_dir)?;
    let log_file = fs::File::create(log_path)?;
    let log_err = log_file.try_clone()?;

    let mut cmd = Command::new("/bin/sh");
    cmd.arg(&entrypoint)
        .arg(suite)
        .current_dir(bundle_dir)
        .env_remove("CI")
        .env_remove("CAMPFIRE_KEY")
        .env_remove("EXLR8ENC_KEY")
        .env_remove("CAMPFIRE_KEY_FILE")
        .env("TERN_TSP", "0")
        .env("HWTEST_ROOT", bundle_dir)
        .env("HWTEST_OUT", out_dir)
        .env("HWTEST_IMAGE", image_id)
        .env("TESSERA_REQUIRE_GPU", "metal")
        .env("TESSERA_CASES_REPORT", out_dir.join("cases.jsonl"))
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn {}", entrypoint.display()))?;

    supervise_child_process(
        &mut child,
        None,
        lease_id,
        hw_client,
        gate,
        poll_interval,
        heartbeat_interval,
        job_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn supervise_child_process(
    child: &mut tokio::process::Child,
    docker_container: Option<&str>,
    lease_id: &str,
    hw_client: Option<&CampfireHwClient>,
    gate: &mut PauseGate,
    poll_interval: Duration,
    heartbeat_interval: Duration,
    job_timeout: Duration,
) -> Result<JobOutcome> {
    let start = Instant::now();
    let mut last_hb = Instant::now();
    gate.reset_preempt_timer();

    let mut ticker = tokio::time::interval(poll_interval.max(Duration::from_millis(50)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            status = child.wait() => {
                let st = status.context("failed waiting for hw test process")?;
                return Ok(JobOutcome::Finished {
                    exit_code: st.code().unwrap_or(1),
                    duration_ms: start.elapsed().as_millis() as u64,
                });
            }
            _ = ticker.tick() => {
                if start.elapsed() >= job_timeout {
                    stop_docker_if_set(docker_container).await;
                    terminate_child_with_grace(child, Duration::from_secs(5)).await;
                    return Ok(JobOutcome::Timeout {
                        detail: format!("job exceeded {}s", job_timeout.as_secs()),
                    });
                }

                let eval = gate.evaluate().await;
                let telemetry = HwTelemetry {
                    gpu_util_pct: eval.gpu_util_pct,
                    vram_used_mib: eval.vram_used_mib,
                };

                if let Some(client) = hw_client
                    && last_hb.elapsed() >= heartbeat_interval
                {
                    let hb_status = client.send_heartbeat(lease_id, &telemetry).await;
                    last_hb = Instant::now();
                    if hb_status == "cancelled" || hb_status == "expired" {
                        stop_docker_if_set(docker_container).await;
                        terminate_child_with_grace(child, Duration::from_secs(5)).await;
                        return Ok(JobOutcome::Cancelled {
                            detail: format!("heartbeat:{hb_status}"),
                        });
                    }
                }

                if gate.should_preempt() {
                    stop_docker_if_set(docker_container).await;
                    terminate_child_with_grace(child, Duration::from_secs(5)).await;
                    return Ok(JobOutcome::Preempted {
                        reason: eval.reason,
                    });
                }
            }
        }
    }
}

async fn stop_docker_if_set(container: Option<&str>) {
    if let Some(name) = container {
        let _ = Command::new("docker")
            .args(["rm", "-f", name])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
}

async fn prepare_docker_image(image: &str, digest: &str) -> Result<String> {
    validate_oci_digest(digest)?;
    let image_ref = format!("{image}@{digest}");
    let pull = Command::new("docker")
        .args(["pull", "-q", &image_ref])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute `docker pull`")?;
    if !pull.status.success() {
        bail!(
            "docker pull failed for {image_ref}: {}",
            String::from_utf8_lossy(&pull.stderr).trim()
        );
    }
    let inspect = Command::new("docker")
        .args([
            "image",
            "inspect",
            "--format",
            "{{join .RepoDigests \" \"}}",
            &image_ref,
        ])
        .stdin(Stdio::null())
        .output()
        .await
        .context("failed to execute `docker image inspect`")?;
    let digests = String::from_utf8_lossy(&inspect.stdout);
    if !digests.contains(digest) {
        bail!("OCI digest verification failed for {image_ref}");
    }
    Ok(image_ref)
}

async fn download_and_extract_tar_gz(
    client: &Client,
    url: &str,
    expected_sha256: &str,
    dest_dir: &Path,
) -> Result<()> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?;
    if !resp.status().is_success() {
        bail!("download {url} returned HTTP {}", resp.status().as_u16());
    }
    let bytes = resp.bytes().await?;
    let got_sha = sha256_hex(&bytes);
    let clean_expected = expected_sha256
        .strip_prefix("sha256:")
        .unwrap_or(expected_sha256);
    if !got_sha.eq_ignore_ascii_case(clean_expected) {
        bail!("SHA-256 mismatch for {url} (want={clean_expected}, got={got_sha})");
    }

    fs::create_dir_all(dest_dir)?;
    let decoder = GzDecoder::new(&bytes[..]);
    let mut archive = Archive::new(decoder);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let rel = entry.path()?.into_owned();
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, Component::ParentDir | Component::RootDir))
        {
            bail!("unsafe archive entry path: {}", rel.display());
        }
        let target = dest_dir.join(&rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        entry.unpack(&target)?;
    }
    Ok(())
}

async fn prepare_oci_bundle(
    client: &Client,
    image: &str,
    digest: &str,
    cache_dir: &Path,
) -> Result<PathBuf> {
    let hex = validate_oci_digest(digest)?;
    let bundle_dir = cache_dir.join("bundles").join(hex);
    if bundle_dir.join(".verified").is_file() {
        return Ok(bundle_dir);
    }

    let Some((reg, repo_path)) = image.split_once('/') else {
        bail!("invalid OCI bundle image ref `{image}`");
    };
    let reg_base = std::env::var("OCI_REGISTRY_BASE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("https://{reg}"));

    let token_url = format!("{reg_base}/token?scope=repository:{repo_path}:pull");
    let bearer = match client.get(&token_url).send().await {
        Ok(r) if r.status().is_success() => r.json::<Value>().await.ok().and_then(|v| {
            v.get("token")
                .or_else(|| v.get("access_token"))
                .and_then(Value::as_str)
                .map(str::to_string)
        }),
        _ => None,
    };

    let man_url = format!("{reg_base}/v2/{repo_path}/manifests/{digest}");
    let mut man_req = client.get(&man_url).header(
        "Accept",
        "application/vnd.oci.image.manifest.v1+json, application/vnd.oci.artifact.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json",
    );
    if let Some(ref tok) = bearer {
        man_req = man_req.bearer_auth(tok);
    }
    let man_resp = man_req.send().await?;
    if !man_resp.status().is_success() {
        bail!(
            "OCI bundle manifest fetch failed (HTTP {})",
            man_resp.status().as_u16()
        );
    }
    let man_bytes = man_resp.bytes().await?;
    let got_man = format!("sha256:{}", sha256_hex(&man_bytes));
    if got_man != digest {
        bail!("OCI bundle manifest SHA-256 mismatch (want={digest}, got={got_man})");
    }
    let man_json: Value = serde_json::from_slice(&man_bytes)?;
    let layers = man_json
        .get("layers")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("OCI bundle manifest missing layers"))?;
    let layer_digest = layers
        .iter()
        .find(|l| {
            l.get("mediaType").and_then(Value::as_str)
                == Some("application/vnd.kindling.hwtest.bundle.v1+tar+gzip")
        })
        .or_else(|| layers.first())
        .and_then(|l| l.get("digest"))
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("OCI bundle manifest missing layer digest"))?;
    validate_oci_digest(layer_digest)?;

    let blob_url = format!("{reg_base}/v2/{repo_path}/blobs/{layer_digest}");
    let mut blob_req = client.get(&blob_url);
    if let Some(ref tok) = bearer {
        blob_req = blob_req.bearer_auth(tok);
    }
    let blob_resp = blob_req.send().await?;
    if !blob_resp.status().is_success() {
        bail!(
            "OCI bundle blob fetch failed (HTTP {})",
            blob_resp.status().as_u16()
        );
    }
    let blob_bytes = blob_resp.bytes().await?;
    let got_blob = format!("sha256:{}", sha256_hex(&blob_bytes));
    if got_blob != layer_digest {
        bail!("OCI bundle blob SHA-256 mismatch (want={layer_digest}, got={got_blob})");
    }

    let tmp_dir = cache_dir
        .join("bundles")
        .join(format!(".tmp-{hex}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir)?;
    let decoder = GzDecoder::new(&blob_bytes[..]);
    let mut archive = Archive::new(decoder);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let rel = entry.path()?.into_owned();
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, Component::ParentDir | Component::RootDir))
        {
            let _ = fs::remove_dir_all(&tmp_dir);
            bail!("unsafe path in OCI bundle: {}", rel.display());
        }
        let target = tmp_dir.join(&rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        entry.unpack(&target)?;
    }
    fs::write(tmp_dir.join(".verified"), b"ok\n")?;
    let _ = fs::remove_dir_all(&bundle_dir);
    fs::rename(&tmp_dir, &bundle_dir)?;
    Ok(bundle_dir)
}

#[allow(clippy::too_many_arguments)]
async fn execute_k8s_job(
    k8s_cfg: &K8sJobConfig,
    job_dir: &Path,
    out_dir: &Path,
    log_path: &Path,
    lease_id: &str,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    poll_interval: Duration,
    heartbeat_interval: Duration,
    job_timeout: Duration,
) -> Result<JobOutcome> {
    let manifest = build_k8s_job_manifest(k8s_cfg);
    let manifest_path = job_dir.join("job.json");
    fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;

    // Clean any stale job with the same name, then apply.
    delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
    let apply = Command::new("kubectl")
        .args([
            "-n",
            &k8s_cfg.namespace,
            "apply",
            "-f",
            &manifest_path.display().to_string(),
        ])
        .stdin(Stdio::null())
        .output()
        .await
        .context("failed to execute `kubectl apply`")?;
    if !apply.status.success() {
        bail!(
            "kubectl apply failed: {}",
            String::from_utf8_lossy(&apply.stderr).trim()
        );
    }

    let start = Instant::now();
    let mut last_hb = Instant::now();
    gate.reset_preempt_timer();
    let step_sleep = poll_interval.max(Duration::from_secs(1));

    let outcome = loop {
        if start.elapsed() >= job_timeout {
            delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
            break JobOutcome::Timeout {
                detail: format!("k8s job exceeded {}s", job_timeout.as_secs()),
            };
        }

        let eval = gate.evaluate().await;
        let telemetry = HwTelemetry {
            gpu_util_pct: eval.gpu_util_pct,
            vram_used_mib: eval.vram_used_mib,
        };
        if last_hb.elapsed() >= heartbeat_interval {
            let hb_st = hw_client.send_heartbeat(lease_id, &telemetry).await;
            last_hb = Instant::now();
            if hb_st == "cancelled" || hb_st == "expired" {
                delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
                break JobOutcome::Cancelled {
                    detail: format!("heartbeat:{hb_st}"),
                };
            }
        }
        if gate.should_preempt() {
            delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
            break JobOutcome::Preempted {
                reason: eval.reason,
            };
        }

        let get_out = Command::new("kubectl")
            .args([
                "-n",
                &k8s_cfg.namespace,
                "get",
                "job",
                &k8s_cfg.job_name,
                "-o",
                "json",
            ])
            .stdin(Stdio::null())
            .output()
            .await;

        if let Ok(out) = get_out
            && out.status.success()
            && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
        {
            let succeeded = val
                .pointer("/status/succeeded")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let failed = val
                .pointer("/status/failed")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if succeeded > 0 || failed > 0 {
                // Collect logs & extract result markers before deleting Job.
                let logs_out = Command::new("kubectl")
                    .args([
                        "-n",
                        &k8s_cfg.namespace,
                        "logs",
                        &format!("job/{}", k8s_cfg.job_name),
                        "-c",
                        "hwtest",
                    ])
                    .stdin(Stdio::null())
                    .output()
                    .await;
                if let Ok(lout) = logs_out {
                    let raw = String::from_utf8_lossy(&lout.stdout);
                    let (res_json, clean_log) = extract_k8s_result_markers(&raw);
                    let _ = fs::write(log_path, clean_log.as_bytes());
                    if let Some(rj) = res_json {
                        let _ = fs::write(out_dir.join("result.json"), rj.as_bytes());
                    }
                }
                delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
                break JobOutcome::Finished {
                    exit_code: if succeeded > 0 { 0 } else { 1 },
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        }

        // Check pod waiting reason for immediate InvalidImageName failure.
        if let Ok(pod_out) = Command::new("kubectl")
            .args([
                "-n",
                &k8s_cfg.namespace,
                "get",
                "pods",
                "-l",
                &format!("job-name={}", k8s_cfg.job_name),
                "-o",
                "jsonpath={.items[0].status.containerStatuses[0].state.waiting.reason}",
            ])
            .stdin(Stdio::null())
            .output()
            .await
            && pod_out.status.success()
        {
            let reason = String::from_utf8_lossy(&pod_out.stdout).trim().to_string();
            if reason == "InvalidImageName" {
                delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
                break JobOutcome::ImagePullFailed { detail: reason };
            }
        }

        tokio::time::sleep(step_sleep).await;
    };

    Ok(outcome)
}

async fn delete_k8s_job(namespace: &str, job_name: &str) {
    let _ = Command::new("kubectl")
        .args([
            "-n",
            namespace,
            "delete",
            "job",
            job_name,
            "--ignore-not-found=true",
            "--propagation-policy=Background",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;
}

fn resolve_k8s_namespace(explicit: Option<&str>) -> String {
    if let Some(ns) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return ns.to_string();
    }
    if let Ok(env_ns) = std::env::var("K8S_NAMESPACE")
        && !env_ns.trim().is_empty()
    {
        return env_ns.trim().to_string();
    }
    if let Ok(sa_ns) = fs::read_to_string("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
        && !sa_ns.trim().is_empty()
    {
        return sa_ns.trim().to_string();
    }
    "campfire-hw".to_string()
}

/// Executes one claimed lease end-to-end (verify artifact, re-check pause gate,
/// execute via Docker/Metal/K8s, handle preemption/cancellation/result upload).
#[allow(clippy::too_many_arguments)]
pub async fn execute_claimed_lease(
    lease: &HwLease,
    executor: ExecutorKind,
    device: &HardwareDeviceProfile,
    args: &HwRunnerArgs,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    work_root: &Path,
    cache_dir: &Path,
) -> Result<JobOutcome> {
    if !ALLOWED_SUITES.contains(&lease.suite.as_str()) {
        hw_client
            .release_lease(
                &lease.lease_id,
                "error",
                &format!("unsupported suite: {}", lease.suite),
            )
            .await?;
        bail!("refusing non-allowlisted suite `{}`", lease.suite);
    }
    if let Err(err) = validate_commit_sha(&lease.sha) {
        hw_client
            .release_lease(&lease.lease_id, "error", "invalid sha")
            .await?;
        return Err(err);
    }

    let safe_id = sanitize_name_token(&lease.lease_id, 40);
    let job_dir = work_root.join(format!("job_{safe_id}"));
    let out_dir = job_dir.join("out");
    let log_path = job_dir.join("job.log");
    fs::create_dir_all(&out_dir)?;

    let poll_interval = Duration::from_secs(args.poll_secs.max(1));
    let hb_secs = lease
        .heartbeat_interval_s
        .filter(|&s| s > 0 && s < args.heartbeat_secs)
        .unwrap_or(args.heartbeat_secs)
        .max(1);
    let heartbeat_interval = Duration::from_secs(hb_secs);
    let job_timeout = Duration::from_secs(args.job_timeout_secs.max(1));

    let artifact = lease.artifact.as_ref();
    let image_id = lease
        .image
        .clone()
        .or_else(|| artifact.and_then(|a| a.digest.clone()))
        .unwrap_or_else(|| format!("{}:{}", executor.as_str(), lease.sha));

    // Re-check pause-gate right before launching GPU work.
    let pre_eval = gate.evaluate().await;
    if pre_eval.holding_pause {
        hw_client
            .release_lease(&lease.lease_id, "preempted_by_owner", &pre_eval.reason)
            .await?;
        let _ = fs::remove_dir_all(&job_dir);
        return Ok(JobOutcome::Preempted {
            reason: pre_eval.reason,
        });
    }

    let outcome = match executor {
        ExecutorKind::Docker => {
            let Some(art) = artifact else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI artifact")
                    .await?;
                bail!("docker executor requires lease artifact");
            };
            let (Some(img), Some(dig)) = (art.image.as_deref(), art.digest.as_deref()) else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI image or digest")
                    .await?;
                bail!("docker executor requires artifact.image and artifact.digest");
            };
            let image_ref = match prepare_docker_image(img, dig).await {
                Ok(r) => r,
                Err(err) => {
                    hw_client
                        .release_lease(&lease.lease_id, "error", &err.to_string())
                        .await?;
                    let _ = fs::remove_dir_all(&job_dir);
                    return Err(err);
                }
            };
            let weights_dir = cache_dir.join("weights");
            if suite_needs_network(&lease.suite) {
                fs::create_dir_all(&weights_dir)?;
            }
            let container_name = format!("campfire-hw-{safe_id}");
            let docker_cfg = DockerJobConfig {
                container_name: container_name.clone(),
                backend: device.backend.clone(),
                gpu_spec: device.gpu_spec.clone(),
                suite: lease.suite.clone(),
                image_ref,
                out_dir: out_dir.clone(),
                weights_cache_dir: weights_dir,
            };
            let docker_args = build_docker_run_args(&docker_cfg);
            let log_file = fs::File::create(&log_path)?;
            let log_err = log_file.try_clone()?;
            let mut child = Command::new("docker")
                .args(&docker_args)
                .env_remove("CAMPFIRE_KEY")
                .env_remove("EXLR8ENC_KEY")
                .env_remove("CAMPFIRE_KEY_FILE")
                .stdin(Stdio::null())
                .stdout(Stdio::from(log_file))
                .stderr(Stdio::from(log_err))
                .spawn()
                .context("failed to spawn `docker run`")?;

            supervise_child_process(
                &mut child,
                Some(&container_name),
                &lease.lease_id,
                Some(hw_client),
                gate,
                poll_interval,
                heartbeat_interval,
                job_timeout,
            )
            .await?
        }
        ExecutorKind::Metal => {
            let bundle_dir = if let Some(local) = artifact.and_then(|a| a.local_bundle_dir.as_ref())
            {
                local.clone()
            } else if let Some(art) = artifact
                && art.kind.as_deref() == Some("oci_bundle")
                && let (Some(img), Some(dig)) = (art.image.as_deref(), art.digest.as_deref())
            {
                prepare_oci_bundle(&hw_client.client, img, dig, cache_dir).await?
            } else if let Some(art) = artifact
                && let (Some(url), Some(sha)) =
                    (art.archive_url.as_deref(), art.archive_sha256.as_deref())
            {
                let extracted = job_dir.join("bundle");
                download_and_extract_tar_gz(&hw_client.client, url, sha, &extracted).await?;
                extracted
            } else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing native bundle artifact")
                    .await?;
                let _ = fs::remove_dir_all(&job_dir);
                bail!(
                    "native Metal executor requires an oci_bundle, archive_url, or local_bundle_dir"
                );
            };

            run_native_metal_bundle(
                &bundle_dir,
                &lease.suite,
                &image_id,
                &out_dir,
                &log_path,
                &lease.lease_id,
                Some(hw_client),
                gate,
                poll_interval,
                heartbeat_interval,
                job_timeout,
            )
            .await?
        }
        ExecutorKind::K8s => {
            let Some(art) = artifact else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI artifact")
                    .await?;
                bail!("k8s executor requires lease artifact");
            };
            let (Some(img), Some(dig)) = (art.image.as_deref(), art.digest.as_deref()) else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI image or digest")
                    .await?;
                bail!("k8s executor requires artifact.image and artifact.digest");
            };
            validate_oci_digest(dig)?;
            let gpu_res = args
                .k8s_gpu_resource
                .clone()
                .or_else(|| default_k8s_gpu_resource(&device.backend).map(str::to_string));
            let tol_key = args.k8s_toleration_key.clone().or_else(|| gpu_res.clone());
            let node = args
                .k8s_node
                .clone()
                .or_else(|| std::env::var("K8S_NODE").ok())
                .or_else(|| std::env::var("NODE_NAME").ok())
                .filter(|s| !s.trim().is_empty());

            let k8s_cfg = K8sJobConfig {
                job_name: format!("campfire-hw-{safe_id}"),
                namespace: resolve_k8s_namespace(args.k8s_namespace.as_deref()),
                backend: device.backend.clone(),
                suite: lease.suite.clone(),
                image_ref: format!("{img}@{dig}"),
                image_id: image_id.clone(),
                node,
                gpu_resource: gpu_res,
                toleration_key: tol_key,
                image_pull_secret: args.k8s_image_pull_secret.clone(),
                cpu_limit: args.k8s_cpu_limit.clone(),
                mem_limit: args.k8s_mem_limit.clone(),
                active_deadline_secs: args.job_timeout_secs,
            };

            execute_k8s_job(
                &k8s_cfg,
                &job_dir,
                &out_dir,
                &log_path,
                &lease.lease_id,
                hw_client,
                gate,
                poll_interval,
                heartbeat_interval,
                job_timeout,
            )
            .await?
        }
    };

    match &outcome {
        JobOutcome::Preempted { reason } => {
            hw_client
                .release_lease(&lease.lease_id, "preempted_by_owner", reason)
                .await?;
        }
        JobOutcome::Cancelled { .. } => {}
        JobOutcome::ImagePullFailed { detail } => {
            hw_client
                .release_lease(&lease.lease_id, "image_pull_failed", detail)
                .await?;
        }
        JobOutcome::Timeout { detail } => {
            let result_val = assemble_result_json(
                &out_dir.join("result.json"),
                &out_dir.join("cases.jsonl"),
                &log_path,
                lease,
                &image_id,
                device,
                124,
                args.job_timeout_secs * 1000,
            );
            let _ = hw_client.upload_result(&lease.lease_id, &result_val).await;
            eprintln!(
                "kindling campfire hw: lease {} timed out ({detail})",
                lease.lease_id
            );
        }
        JobOutcome::Finished {
            exit_code,
            duration_ms,
        } => {
            let result_val = assemble_result_json(
                &out_dir.join("result.json"),
                &out_dir.join("cases.jsonl"),
                &log_path,
                lease,
                &image_id,
                device,
                *exit_code,
                *duration_ms,
            );
            hw_client
                .upload_result(&lease.lease_id, &result_val)
                .await?;
        }
    }

    let _ = fs::remove_dir_all(&job_dir);
    Ok(outcome)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CycleOutcome {
    Busy(String),
    NoWork,
    Executed(JobOutcome),
}

/// Runs a single register -> evaluate pause-gate -> claim -> execute -> upload/release cycle.
#[allow(clippy::too_many_arguments)]
pub async fn run_single_volunteer_cycle(
    device_id: &str,
    suites: &[String],
    executor: ExecutorKind,
    device: &HardwareDeviceProfile,
    args: &HwRunnerArgs,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    work_root: &Path,
    cache_dir: &Path,
) -> Result<CycleOutcome> {
    let eval: PauseEvaluation = gate.evaluate().await;
    let telemetry = HwTelemetry {
        gpu_util_pct: eval.gpu_util_pct,
        vram_used_mib: eval.vram_used_mib,
    };
    if eval.holding_pause {
        let _ = hw_client
            .send_ping(device_id, "busy_local", &eval.reason, &telemetry)
            .await;
        return Ok(CycleOutcome::Busy(eval.reason));
    }

    let req_id = format!(
        "req-{}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
        std::process::id()
    );
    let (maybe_lease, _retry_after) = hw_client
        .claim_unit(device_id, suites, executor, &req_id)
        .await?;
    let Some(lease) = maybe_lease else {
        return Ok(CycleOutcome::NoWork);
    };

    let _ = hw_client
        .send_ping(
            device_id,
            "running",
            &format!("lease:{}:{}", lease.lease_id, lease.suite),
            &telemetry,
        )
        .await;

    let outcome = execute_claimed_lease(
        &lease, executor, device, args, hw_client, gate, work_root, cache_dir,
    )
    .await?;
    Ok(CycleOutcome::Executed(outcome))
}

/// SIGTERM listener; Windows has no SIGTERM, so there it never fires and Ctrl-C is the stop signal.
struct SigTerm(#[cfg(unix)] tokio::signal::unix::Signal);

impl SigTerm {
    fn install() -> Result<Self> {
        #[cfg(unix)]
        {
            let sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .context("failed to install SIGTERM handler")?;
            Ok(Self(sig))
        }
        #[cfg(not(unix))]
        Ok(Self())
    }

    async fn recv(&mut self) {
        #[cfg(unix)]
        self.0.recv().await;
        #[cfg(not(unix))]
        std::future::pending::<()>().await;
    }
}

pub async fn run_campfire_hw(paths: &Paths, args: HwRunnerArgs) -> Result<()> {
    // Offline probe mode: requires ZERO auth and ZERO network.
    if args.probe {
        let report = probe_hardware_offline(&args).await?;
        if args.json {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            println!("{}", format_probe_report(&report));
        }
        return Ok(());
    }

    let suites = validate_suites_csv(&args.suites)?;
    let on_error = ErrorPolicy::parse(&args.on_error)?;
    let device = detect_hardware_profile(&args.backend, args.gpu.as_deref())?;
    let available = detect_available_executors(&device.os, &device.backend);
    let executor = resolve_executor(&args.executor, &device.os, &device.backend, &available)?;

    if executor == ExecutorKind::Docker && !command_in_path("docker") {
        bail!("--executor docker requires `docker` in PATH");
    }
    if executor == ExecutorKind::K8s && !command_in_path("kubectl") {
        bail!("--executor k8s requires `kubectl` in PATH");
    }

    let url = args
        .url
        .as_deref()
        .map(|u| u.trim_end_matches('/').to_string())
        .unwrap_or_else(default_campfire_url);
    let client = Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("failed to build HTTP client")?;
    let resolved_key = resolve_campfire_key(args.key_file.as_deref(), &url, paths, &client).await?;
    let hw_client = CampfireHwClient::new(url, resolved_key.key, client);

    let rules = build_pause_rules(&args, &device.backend)?;
    let mut gate = PauseGate::new(
        rules,
        PauseConfig {
            backend: device.backend.clone(),
            idle_dwell: Duration::from_secs(args.pause_idle_secs),
            busy_sustain: Duration::from_secs(args.busy_sustain_secs),
            on_error,
            start_paused: false,
            probe_timeout: Duration::from_secs(3),
        },
    );

    let initial = gate.evaluate().await;
    let init_telemetry = HwTelemetry {
        gpu_util_pct: initial.gpu_util_pct,
        vram_used_mib: initial.vram_used_mib,
    };
    let (device_id, srv_class) = hw_client
        .register_device(
            &device,
            if initial.holding_pause {
                "busy_local"
            } else {
                "idle"
            },
            &initial.reason,
            &init_telemetry,
        )
        .await?;
    eprintln!(
        "kindling campfire hw: registered device {device_id} ({srv_class}, executor={})",
        executor.as_str()
    );

    let campfire_dir = paths.root().join("campfire");
    let work_root = campfire_dir.join("hw-work");
    let cache_dir = args
        .cache_dir
        .clone()
        .unwrap_or_else(|| campfire_dir.join("hw-cache"));
    let pid_file = campfire_dir.join("hw.pid");
    fs::create_dir_all(&work_root)?;
    fs::create_dir_all(&cache_dir)?;
    let _ = write_atomic(
        &pid_file,
        format!("{}\n", std::process::id()).as_bytes(),
        false,
    );

    let watch_mode = args.watch && !args.once;
    let poll_sleep = Duration::from_secs(args.poll_secs.max(1));

    let mut sigterm = SigTerm::install()?;

    loop {
        let cycle = tokio::select! {
            res = run_single_volunteer_cycle(
                &device_id,
                &suites,
                executor,
                &device,
                &args,
                &hw_client,
                &mut gate,
                &work_root,
                &cache_dir,
            ) => res,
            _ = tokio::signal::ctrl_c() => {
                eprintln!("kindling campfire hw: shutting down");
                break;
            }
            _ = sigterm.recv() => {
                eprintln!("kindling campfire hw: shutting down");
                break;
            }
        };

        match cycle {
            Ok(CycleOutcome::Busy(reason)) => {
                eprintln!("kindling campfire hw: paused ({reason})");
                if !watch_mode {
                    break;
                }
            }
            Ok(CycleOutcome::NoWork) => {
                if !watch_mode {
                    eprintln!("kindling campfire hw: no open test units for {srv_class}");
                    break;
                }
            }
            Ok(CycleOutcome::Executed(outcome)) => {
                eprintln!("kindling campfire hw: job finished ({outcome:?})");
                if !watch_mode {
                    break;
                }
            }
            Err(err) => {
                eprintln!("kindling campfire hw: cycle error: {err}");
                if !watch_mode {
                    let _ = fs::remove_file(&pid_file);
                    return Err(err);
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(poll_sleep) => {}
            _ = tokio::signal::ctrl_c() => break,
            _ = sigterm.recv() => break,
        }
    }

    let _ = fs::remove_file(&pid_file);
    Ok(())
}

use crate::campfire_cli::resolve_campfire_key;
use crate::donate::campfire_url as default_campfire_url;
use crate::gpu::utilization as sample_gpu_utilization;
use crate::machine::{detect_backend_native, get_hostname, host_available_bytes};
use crate::paths::{Paths, write_atomic};
use crate::pause::{
    ErrorPolicy, PauseConfig, PauseEvaluation, PauseGate, PauseRule, sample_vram_mib,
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
mod probe;
pub use probe::*;
mod execution;
pub use execution::*;
mod volunteer;
pub use volunteer::*;

const ALLOWED_SUITES: &[&str] = &[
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

    /// Claim value: k8s runs OCI like docker. Metal is native.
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
struct HwProbeReport {
    pub agent_version: String,
    pub executor: String,
    pub available_executors: Vec<String>,
    pub device: HardwareDeviceProfile,
    pub telemetry: HwTelemetry,
    pub watch: HwWatchSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct HwWatchSummary {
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
    /// Local Metal bundle path override (tests/offline).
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

fn suite_needs_network(suite: &str) -> bool {
    matches!(suite, "golden" | "smoke" | "flagship")
}

fn validate_suites_csv(csv: &str) -> Result<Vec<String>> {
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

fn validate_oci_digest(digest: &str) -> Result<&str> {
    let Some(hex) = digest.strip_prefix("sha256:") else {
        bail!("invalid OCI digest format `{digest}` (expected sha256:<64 hex>)");
    };
    if hex.len() != 64 || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        bail!("invalid OCI digest `{digest}` (expected 64 lowercase hex characters)");
    }
    Ok(hex)
}

fn validate_commit_sha(sha: &str) -> Result<()> {
    if sha.len() != 40 || !sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        bail!("invalid commit sha `{sha}` (expected 40 lowercase hex characters)");
    }
    Ok(())
}

/// Pure `docker run` args for CUDA, ROCm and Intel.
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

use crate::components::{
    self, COMPONENT_REALMARK, COMPONENT_TESSERAX, build_http_client, component_channel_fallback,
    latest_installed_component_bin, read_component_current_version,
};
use crate::control::ensure_component_cli;
use crate::guard::{MIN_TESSERAX_LIVE_VERSION, append_knob_flags, tesserax_supports_live};
use crate::local_state::recipe_workload;
use crate::machine::{
    MachineProbe, apply_tesserax_env, detect_backend_native, fallback_native_probe, probe_machine,
};
use crate::models_cli::check_p2p_required;
use crate::paths::{Paths, write_atomic};
use crate::proto::{InstanceKnobs, MachineInventory};
use crate::recipe::{LIVE_WORKLOAD, parse_knobs};
use crate::recipes_cli::{
    is_v2_target, resolve_recipe_target, resolve_v2_recipe, runtime_tesserax_version, warn_fit,
};
use crate::supervisor::terminate_child;
use crate::update::release_keyring;
use crate::{
    DAEMON_VERSION, portal_url, resolve_bin_with, resolve_installed_tesserax_version,
    tesserax_version,
};
use anyhow::{Context, Result, bail};
use chrono::{SecondsFormat, Utc};
use clap::{ArgAction, Args};
use kindling_release::current_platform;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::process::{Child, Command as TokioCommand};

const REALMARK_BIN_ENV: &str = "KINDLING_REALMARK_BIN";
const BENCH_SCHEMA_V1: &str = "kindling-bench-v1";
pub const DEFAULT_REALMARK_VERSION: &str = "latest";
pub const DEFAULT_API_KEY_ENV: &str = "OPENAI_API_KEY";
#[cfg(windows)]
pub const DEFAULT_PYTHON_BIN: &str = "python";
#[cfg(not(windows))]
pub const DEFAULT_PYTHON_BIN: &str = "python3";

#[derive(Debug, Clone, Args)]
pub struct BenchCliArgs {
    /// Recipe ID, recipe file or directory, `git+<url>#<ref>[:<folder>]`, or HF `owner/name@<sha>`.
    #[arg(conflicts_with = "url")]
    pub target: Option<String>,
    /// Target an already-running OpenAI-compatible endpoint (e.g. `http://127.0.0.1:8080/v1`) without spawning tesserax.
    #[arg(long, conflicts_with = "target")]
    pub url: Option<String>,
    /// Served model name (required when using `--url`).
    #[arg(long)]
    pub model: Option<String>,
    /// Environment variable holding the bearer token for `--url` (default: OPENAI_API_KEY).
    #[arg(long, default_value = DEFAULT_API_KEY_ENV)]
    pub api_key_env: String,
    /// Optional recipe profile name (recipe mode).
    #[arg(long)]
    pub profile: Option<String>,
    /// v2 recipe variant (default: the engine picks).
    #[arg(long)]
    pub variant: Option<String>,
    /// Runtime knobs as `key=value` pairs (e.g. `max_model_len=8192,slots=4`).
    #[arg(long = "knobs", value_delimiter = ',')]
    pub knobs: Vec<String>,
    /// Override max_model_len knob (recipe mode).
    #[arg(long)]
    pub max_model_len: Option<u64>,
    /// Override concurrent slots knob (recipe mode).
    #[arg(long)]
    pub slots: Option<u64>,
    /// Override kv_cache_tokens knob (recipe mode).
    #[arg(long)]
    pub kv_cache_tokens: Option<u64>,
    /// Override served model name (recipe mode).
    #[arg(long)]
    pub name: Option<String>,
    /// Override the default reasoning effort (recipe mode).
    #[arg(long)]
    pub default_reasoning_effort: Option<String>,
    /// Override recipes repository (`owner/repo`, local path, or HTTP URL).
    #[arg(long)]
    pub repo: Option<String>,
    /// Override recipes git ref (branch, tag, or commit).
    #[arg(long = "ref")]
    pub git_ref: Option<String>,
    /// Explicit path to the tesserax binary (recipe mode).
    #[arg(long)]
    pub tesserax: Option<PathBuf>,
    /// Override the state directory path.
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    /// Run Realmark probe before the benchmark.
    #[arg(long)]
    pub probe: bool,
    /// Run Realmark probe only and skip the benchmark.
    #[arg(long)]
    pub probe_only: bool,
    /// Comma-separated concurrency lanes to benchmark (e.g. `1,2,4`).
    #[arg(long, value_delimiter = ',')]
    pub lanes: Vec<u32>,
    /// Measured tasks per lane at every concurrency level.
    #[arg(long)]
    pub tasks: Option<u32>,
    /// Number of benchmark repeats.
    #[arg(long)]
    pub repeats: Option<u32>,
    /// Unscored warmup tasks at the start of each session.
    #[arg(long)]
    pub warmup_tasks: Option<u32>,
    /// Weighted words of earlier completed tasks opening each lane's conversation.
    #[arg(long)]
    pub history_words: Option<u64>,
    /// Context limit override in tokens.
    #[arg(long)]
    pub context_window: Option<u64>,
    /// Total context the server can hold across all concurrent lanes.
    #[arg(long)]
    pub max_server_context: Option<u64>,
    /// JSON object merged into every chat completion request.
    #[arg(long)]
    pub extra_body: Option<String>,
    /// Stop sessions on validation failure and suppress unverified scores.
    #[arg(long)]
    pub strict: bool,
    /// Initial per-request response deadline in seconds.
    #[arg(long)]
    pub timeout: Option<f64>,
    /// Realmark (`ripal.py`) path, overriding lookup and KINDLING_REALMARK_BIN.
    #[arg(long)]
    pub realmark: Option<PathBuf>,
    /// Realmark component version or channel to ensure (default: latest).
    #[arg(long, default_value = DEFAULT_REALMARK_VERSION)]
    pub realmark_version: String,
    /// Python 3 interpreter for Realmark (default: python3).
    #[arg(long, default_value = DEFAULT_PYTHON_BIN)]
    pub python: PathBuf,
    /// Extra passthrough argument forwarded to Realmark (repeatable).
    #[arg(
        long = "realmark-arg",
        action = ArgAction::Append,
        allow_hyphen_values = true
    )]
    pub realmark_args: Vec<String>,
    /// Print one `kindling-bench-v1` JSON to stdout, progress to stderr.
    #[arg(long)]
    pub json: bool,
    /// Atomically write the `kindling-bench-v1` JSON object to this path.
    #[arg(long)]
    pub out: Option<PathBuf>,
    /// Keep raw Realmark telemetry JSON at this path.
    #[arg(long)]
    pub telemetry_out: Option<PathBuf>,
    /// Save the rendered plain-text Realmark card (`*.card.txt`) to this path.
    #[arg(long)]
    pub card_out: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchReport {
    pub schema: String,
    pub status: String,
    pub started_at: String,
    pub duration_s: f64,
    pub environment: BenchEnvironment,
    pub target: BenchTargetInfo,
    pub realmark: Option<Value>,
    pub artifacts: BenchArtifacts,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchEnvironment {
    pub kindling_version: String,
    pub tesserax_version: Option<String>,
    pub realmark_version: Option<String>,
    pub machine: BenchMachine,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchMachine {
    #[serde(flatten)]
    pub inventory: MachineInventory,
    pub device_free_bytes: Option<u64>,
    pub host_available_bytes: u64,
    pub supported: bool,
}

impl From<MachineProbe> for BenchMachine {
    fn from(p: MachineProbe) -> Self {
        Self {
            inventory: p.inventory,
            device_free_bytes: p.device_free_bytes,
            host_available_bytes: p.host_available_bytes,
            supported: p.supported,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchTargetInfo {
    pub mode: String,
    pub recipe: Option<String>,
    pub recipe_sha256: Option<String>,
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    pub knobs: Option<InstanceKnobs>,
    pub model: String,
    pub base_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchArtifacts {
    pub telemetry_path: Option<PathBuf>,
    pub card_path: Option<PathBuf>,
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn create(prefix: &str) -> Result<Self> {
        let dir = std::env::temp_dir().join(format!(
            "kindling-{prefix}-{}-{:016x}",
            std::process::id(),
            rand::random::<u64>()
        ));
        fs::create_dir_all(&dir)
            .with_context(|| format!("failed to create temp dir {}", dir.display()))?;
        Ok(Self { path: dir })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Debug, Clone)]
enum ValidatedTarget {
    Recipe {
        target: String,
        knobs: InstanceKnobs,
    },
    Endpoint {
        base_url: String,
        model: String,
    },
}

fn validate_args(args: &BenchCliArgs) -> Result<ValidatedTarget> {
    if args.target.is_some() && args.url.is_some() {
        bail!("cannot specify both a recipe <target> and --url");
    }
    if args.target.is_none() && args.url.is_none() {
        bail!("specify either a recipe <target> or --url <BASE_URL> --model <MODEL>");
    }

    if !args.lanes.is_empty() {
        let mut seen = BTreeSet::new();
        for &lane in &args.lanes {
            if lane == 0 {
                bail!("--lanes values must be positive integers");
            }
            if !seen.insert(lane) {
                bail!("--lanes contains duplicate concurrency value {lane}");
            }
        }
    }
    if let Some(t) = args.timeout
        && (!t.is_finite() || t <= 0.0)
    {
        bail!("--timeout must be a positive finite number");
    }
    if let Some(ref raw_extra) = args.extra_body {
        let parsed: Value = serde_json::from_str(raw_extra)
            .with_context(|| format!("invalid JSON for --extra-body: `{raw_extra}`"))?;
        if !parsed.is_object() {
            bail!("--extra-body must be a JSON object");
        }
    }

    if let Some(ref raw_url) = args.url {
        let trimmed_url = raw_url.trim().trim_end_matches('/');
        if !(trimmed_url.starts_with("http://") || trimmed_url.starts_with("https://")) {
            bail!("--url must start with http:// or https:// (got `{raw_url}`)");
        }
        let Some(model) = args
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            bail!("--model <MODEL> is required when benchmarking an endpoint with --url");
        };
        if args.profile.is_some()
            || args.variant.is_some()
            || !args.knobs.is_empty()
            || args.max_model_len.is_some()
            || args.slots.is_some()
            || args.kv_cache_tokens.is_some()
            || args.name.is_some()
            || args.default_reasoning_effort.is_some()
            || args.repo.is_some()
            || args.git_ref.is_some()
            || args.tesserax.is_some()
        {
            bail!(
                "recipe options (--profile, --variant, --knobs, --max-model-len, --slots, --kv-cache-tokens, --name, --default-reasoning-effort, --repo, --ref, --tesserax) cannot be used with --url"
            );
        }
        return Ok(ValidatedTarget::Endpoint {
            base_url: trimmed_url.to_string(),
            model: model.to_string(),
        });
    }

    if args.model.is_some() {
        bail!(
            "use --name to override the served model name in recipe mode (--model is only for --url endpoint mode)"
        );
    }

    let target = args
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("recipe <target> must not be empty"))?
        .to_string();
    let knobs = parse_knobs(
        &args.knobs,
        InstanceKnobs {
            max_model_len: args.max_model_len,
            slots: args.slots,
            kv_cache_tokens: args.kv_cache_tokens,
            served_model_name: args.name.clone(),
            default_reasoning_effort: args.default_reasoning_effort.clone(),
        },
    )?;

    Ok(ValidatedTarget::Recipe { target, knobs })
}

fn is_offline_mode() -> bool {
    std::env::var("KINDLING_OFFLINE")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"))
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn round_duration_s(elapsed: Duration) -> f64 {
    (elapsed.as_secs_f64() * 1000.0).round() / 1000.0
}

pub async fn ensure_tesserax_bin(paths: &Paths, explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(found) = resolve_bin_with(paths, explicit) {
        return Ok(found);
    }
    if is_offline_mode() {
        bail!(
            "tesserax binary not found and KINDLING_OFFLINE is set. Install it with `kindling system components import <bundle>` or pass `--tesserax <path>`."
        );
    }

    let portal_base = portal_url();
    let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
    let platform = current_platform()?;
    let backend = resolve_bench_backend();
    let version = component_channel_fallback(
        &client,
        &portal_base,
        COMPONENT_TESSERAX,
        "stable",
        tesserax_version(),
        release_keyring(),
    )
    .await;
    eprintln!("kindling: installing tesserax {version} ({platform})...");
    ensure_component_cli(
        &client,
        &portal_base,
        paths,
        COMPONENT_TESSERAX,
        &version,
        &backend,
        platform,
        release_keyring(),
    )
    .await
    .map_err(|e| {
        anyhow::anyhow!(
            "tesserax is not installed and automatic download failed: {e}\nRun `kindling system components install tesserax` or pass `--tesserax <path>`."
        )
    })
}

fn resolve_bench_backend() -> String {
    if let Ok(env_b) = std::env::var("KINDLING_BACKEND") {
        let trimmed = env_b.trim();
        if !trimmed.is_empty() && trimmed != "auto" {
            return trimmed.to_ascii_lowercase();
        }
    }
    detect_backend_native().to_string()
}

async fn resolve_realmark_script(
    paths: &Paths,
    explicit: Option<&Path>,
    version: &str,
) -> Result<(PathBuf, Option<String>)> {
    if let Some(p) = explicit {
        if !p.is_file() {
            bail!("--realmark script not found at {}", p.display());
        }
        return Ok((p.to_path_buf(), None));
    }

    if let Ok(env_path) = std::env::var(REALMARK_BIN_ENV) {
        let trimmed = env_path.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            if !p.is_file() {
                bail!(
                    "{REALMARK_BIN_ENV} points to missing script {}",
                    p.display()
                );
            }
            return Ok((p, None));
        }
    }

    let requested = version.trim();
    if requested.is_empty() {
        bail!("--realmark-version must not be empty");
    }

    if is_offline_mode() {
        if matches!(requested, "latest" | "stable" | "canary") {
            if let Some(cached) = latest_installed_component_bin(paths, COMPONENT_REALMARK) {
                let ver = infer_component_version(paths, &cached);
                return Ok((cached, ver));
            }
            bail!(
                "realmark component not installed and KINDLING_OFFLINE is set. Import a bundle with `kindling system components import <bundle>` or pass `--realmark <path>`."
            );
        }
        let vdir = paths.component_version_dir(COMPONENT_REALMARK, requested);
        for candidate in [vdir.join("ripal.py"), vdir.join(COMPONENT_REALMARK)] {
            if candidate.is_file() {
                return Ok((candidate, Some(requested.to_string())));
            }
        }
        bail!(
            "realmark {requested} is not installed and KINDLING_OFFLINE is set. Pass `--realmark <path>` or import a signed bundle."
        );
    }

    let portal_base = portal_url();
    let backend = resolve_bench_backend();
    let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
    let platform = current_platform()?;
    let path = ensure_component_cli(
        &client,
        &portal_base,
        paths,
        COMPONENT_REALMARK,
        requested,
        &backend,
        platform,
        release_keyring(),
    )
    .await
    .map_err(|e| {
        anyhow::anyhow!(
            "failed to ensure signed realmark component ({requested}): {e}\nRun `kindling system components install realmark` or pass `--realmark <path>`."
        )
    })?;
    let ver = infer_component_version(paths, &path).or_else(|| {
        if matches!(requested, "latest" | "stable" | "canary") {
            None
        } else {
            Some(requested.to_string())
        }
    });
    Ok((path, ver))
}

fn infer_component_version(paths: &Paths, bin_path: &Path) -> Option<String> {
    if let Some(parent) = bin_path.parent()
        && let Some(dir_name) = parent.file_name().and_then(|s| s.to_str())
        && dir_name != "current"
        && components::is_valid_component_version(dir_name)
    {
        return Some(dir_name.to_string());
    }
    read_component_current_version(paths, COMPONENT_REALMARK)
}

fn build_realmark_args(
    args: &BenchCliArgs,
    base_url: &str,
    model: &str,
    telemetry_path: &Path,
    summary_path: &Path,
    is_endpoint_mode: bool,
) -> Vec<String> {
    let mut out = vec![
        "--base-url".to_string(),
        base_url.to_string(),
        "--model".to_string(),
        model.to_string(),
        "--output".to_string(),
        telemetry_path.to_string_lossy().into_owned(),
        "--summary-output".to_string(),
        summary_path.to_string_lossy().into_owned(),
    ];

    if is_endpoint_mode || args.api_key_env != DEFAULT_API_KEY_ENV {
        out.push("--api-key-env".to_string());
        out.push(args.api_key_env.clone());
    }

    if args.probe_only {
        out.push("--probe-only".to_string());
    } else if args.probe {
        out.push("--probe".to_string());
    }

    if !args.lanes.is_empty() {
        out.push("--lanes".to_string());
        for lane in &args.lanes {
            out.push(lane.to_string());
        }
    }

    if let Some(tasks) = args.tasks {
        out.push("--tasks".to_string());
        out.push(tasks.to_string());
    }
    if let Some(repeats) = args.repeats {
        out.push("--repeats".to_string());
        out.push(repeats.to_string());
    }
    if let Some(warmup) = args.warmup_tasks {
        out.push("--warmup-tasks".to_string());
        out.push(warmup.to_string());
    }
    if let Some(history_words) = args.history_words {
        out.push("--history-words".to_string());
        out.push(history_words.to_string());
    }
    if let Some(ctx) = args.context_window {
        out.push("--context-window".to_string());
        out.push(ctx.to_string());
    }
    if let Some(max_ctx) = args.max_server_context {
        out.push("--max-server-context".to_string());
        out.push(max_ctx.to_string());
    }
    if let Some(ref extra_body) = args.extra_body {
        out.push("--extra-body".to_string());
        out.push(extra_body.clone());
    }
    if args.strict {
        out.push("--strict".to_string());
    }
    if let Some(timeout) = args.timeout {
        out.push("--timeout".to_string());
        out.push(timeout.to_string());
    }

    if args.json {
        out.push("--ui".to_string());
        out.push("plain".to_string());
        out.push("--color".to_string());
        out.push("never".to_string());
        out.push("--quiet".to_string());
    }

    for extra in &args.realmark_args {
        out.push(extra.clone());
    }

    out
}

fn pick_ephemeral_port(host: &str) -> Result<u16> {
    let listener = std::net::TcpListener::bind((host, 0))
        .with_context(|| format!("failed to bind ephemeral port on {host}"))?;
    Ok(listener.local_addr()?.port())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownSignal {
    Interrupt,
    #[cfg(unix)]
    Terminate,
}

impl ShutdownSignal {
    fn exit_code(self) -> i32 {
        match self {
            Self::Interrupt => 130,
            #[cfg(unix)]
            Self::Terminate => 143,
        }
    }

    fn description(self) -> &'static str {
        match self {
            Self::Interrupt => "interrupted by SIGINT",
            #[cfg(unix)]
            Self::Terminate => "terminated by SIGTERM",
        }
    }
}

pub async fn wait_for_shutdown_signal() -> ShutdownSignal {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        tokio::select! {
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => ShutdownSignal::Terminate,
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => ShutdownSignal::Interrupt,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        ShutdownSignal::Interrupt
    }
}

async fn wait_for_tesserax_ready(
    child: &mut Child,
    http: &Client,
    base_url: &str,
) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(300);
    while Instant::now() < deadline {
        match child.try_wait() {
            Ok(Some(status)) => {
                return Err(format!(
                    "tesserax exited before becoming ready (status {status})"
                ));
            }
            Err(err) => {
                return Err(format!("failed checking tesserax status: {err}"));
            }
            Ok(None) => {}
        }
        if let Ok(resp) = http.get(format!("{base_url}/health")).send().await
            && resp.status().is_success()
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(format!(
        "timed out waiting for tesserax to become ready at {base_url}"
    ))
}

fn find_rendered_card_source(summary: Option<&Value>, telemetry_path: &Path) -> Option<PathBuf> {
    if let Some(card_str) = summary
        .and_then(|v| v.get("artifacts"))
        .and_then(|a| a.get("card_path"))
        .and_then(|p| p.as_str())
    {
        let p = PathBuf::from(card_str);
        if p.is_file() {
            return Some(p);
        }
    }
    let default_card = telemetry_path.with_extension("card.txt");
    if default_card.is_file() {
        return Some(default_card);
    }
    None
}

fn evaluate_bench_outcome(
    realmark_exit_code: Option<i32>,
    signal_hit: Option<ShutdownSignal>,
    summary: Option<&Value>,
    summary_parse_err: Option<&str>,
    tesserax_early_exit: Option<&str>,
) -> (String, Option<String>, i32) {
    let summary_status = summary
        .and_then(|v| v.get("status"))
        .and_then(|s| s.as_str());
    let suite_complete = summary
        .and_then(|v| v.get("suite_complete"))
        .and_then(|b| b.as_bool());
    let summary_mode = summary.and_then(|v| v.get("mode")).and_then(|s| s.as_str());
    let termination_reason = summary
        .and_then(|v| v.get("termination_reason"))
        .and_then(|s| s.as_str())
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            summary
                .and_then(|v| v.get("context_error"))
                .and_then(|s| s.as_str())
                .filter(|s| !s.trim().is_empty())
        });

    if let Some(sig) = signal_hit {
        let status = match summary_status {
            Some("partial") => "partial",
            _ => "failed",
        };
        let err = termination_reason
            .map(|r| format!("{}: {r}", sig.description()))
            .unwrap_or_else(|| sig.description().to_string());
        return (status.to_string(), Some(err), sig.exit_code());
    }

    if let Some(err) = summary_parse_err {
        let code = realmark_exit_code.filter(|&c| c != 0).unwrap_or(1);
        return ("failed".to_string(), Some(err.to_string()), code);
    }

    let exit_ok = realmark_exit_code == Some(0);
    let summary_ok = match summary_status {
        Some("ok") => true,
        Some("partial") | Some("failed") => false,
        Some(_) => false,
        None => {
            summary.is_some()
                && (summary_mode == Some("probe_only") || suite_complete == Some(true))
        }
    };

    if exit_ok && summary_ok {
        return ("ok".to_string(), None, 0);
    }

    let status = if summary_status == Some("partial") {
        "partial"
    } else {
        "failed"
    };

    let mut reasons = Vec::new();
    if let Some(code) = realmark_exit_code
        && code != 0
    {
        reasons.push(format!("realmark exited with code {code}"));
    }
    if let Some(reason) = termination_reason {
        reasons.push(reason.to_string());
    } else if summary.is_none() {
        reasons.push("realmark did not produce a summary JSON file".to_string());
    } else if !summary_ok {
        let st = summary_status.unwrap_or("incomplete");
        reasons.push(format!("realmark reported status `{st}`"));
    }
    if let Some(tx_err) = tesserax_early_exit {
        reasons.push(tx_err.to_string());
    }

    let err_msg = if reasons.is_empty() {
        "benchmark did not complete cleanly".to_string()
    } else {
        reasons.join("; ")
    };
    let exit_code = realmark_exit_code.filter(|&c| c != 0).unwrap_or(1);
    (status.to_string(), Some(err_msg), exit_code)
}

fn emit_report(args: &BenchCliArgs, report: &BenchReport) -> Result<()> {
    let serialized = serde_json::to_string_pretty(report)
        .context("failed to serialize kindling-bench-v1 report")?;
    if let Some(ref out_path) = args.out {
        write_atomic(out_path, format!("{serialized}\n").as_bytes(), false)
            .with_context(|| format!("failed to write benchmark output {}", out_path.display()))?;
    }
    if args.json {
        println!("{serialized}");
    } else if let Some(ref err) = report.error {
        eprintln!("kindling bench: {err}");
    }
    Ok(())
}

mod run;
pub use run::*;

#[cfg(test)]
mod bench_cli_test;

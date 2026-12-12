use crate::components::{
    self, COMPONENT_REALMARK, COMPONENT_TESSERAX, build_http_client, ensure_with_config,
    latest_installed_component_bin, read_component_current_version,
    resolve_component_channel_or_fallback,
};
use crate::guard::append_knob_flags;
use crate::machine::{
    MachineProbe, apply_tesserax_env, detect_backend_native, fallback_native_probe, probe_machine,
};
use crate::paths::{Paths, write_atomic};
use crate::proto::{InstanceKnobs, MachineInventory};
use crate::recipe::validate_knobs;
use crate::recipes_cli::resolve_recipe_target;
use crate::supervisor::terminate_child;
use crate::update::{current_platform, release_keyring};
use crate::{
    DAEMON_VERSION, portal_url, resolve_installed_tesserax_version,
    resolve_tesserax_bin_with_override, tesserax_version,
};
use anyhow::{Context, Result, bail};
use chrono::{SecondsFormat, Utc};
use clap::{ArgAction, Args};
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

pub const REALMARK_BIN_ENV: &str = "KINDLING_REALMARK_BIN";
pub const BENCH_SCHEMA_V1: &str = "kindling-bench-v1";
pub const DEFAULT_REALMARK_VERSION: &str = "latest";
pub const DEFAULT_API_KEY_ENV: &str = "OPENAI_API_KEY";
#[cfg(windows)]
pub const DEFAULT_PYTHON_BIN: &str = "python";
#[cfg(not(windows))]
pub const DEFAULT_PYTHON_BIN: &str = "python3";

#[derive(Debug, Clone, Args)]
pub struct BenchCliArgs {
    /// Recipe ID, local recipe TOML/directory, or pinned Hugging Face repo (`owner/name@<sha>`).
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
    /// Explicit path to the Realmark (`ripal.py`) script (overrides component lookup and KINDLING_REALMARK_BIN).
    #[arg(long)]
    pub realmark: Option<PathBuf>,
    /// Realmark component version or channel to ensure (default: latest).
    #[arg(long, default_value = DEFAULT_REALMARK_VERSION)]
    pub realmark_version: String,
    /// Path to Python 3 interpreter used to invoke Realmark (default: python3).
    #[arg(long, default_value = DEFAULT_PYTHON_BIN)]
    pub python: PathBuf,
    /// Extra passthrough argument forwarded to Realmark (repeatable).
    #[arg(
        long = "realmark-arg",
        action = ArgAction::Append,
        allow_hyphen_values = true
    )]
    pub realmark_args: Vec<String>,
    /// Route progress to stderr and print one machine-readable `kindling-bench-v1` JSON object to stdout.
    #[arg(long)]
    pub json: bool,
    /// Atomically write the `kindling-bench-v1` JSON object to this path.
    #[arg(long)]
    pub out: Option<PathBuf>,
    /// Persist the raw Realmark telemetry JSON (`--output <PATH>`) instead of discarding it.
    #[arg(long)]
    pub telemetry_out: Option<PathBuf>,
    /// Save the rendered plain-text Realmark card (`*.card.txt`) to this path.
    #[arg(long)]
    pub card_out: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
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
pub struct BenchEnvironment {
    pub kindling_version: String,
    pub tesserax_version: Option<String>,
    pub realmark_version: Option<String>,
    pub machine: BenchMachine,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchMachine {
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
pub struct BenchTargetInfo {
    pub mode: String,
    pub recipe: Option<String>,
    pub recipe_sha256: Option<String>,
    pub profile: Option<String>,
    pub knobs: Option<InstanceKnobs>,
    pub model: String,
    pub base_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchArtifacts {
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
            || !args.knobs.is_empty()
            || args.max_model_len.is_some()
            || args.slots.is_some()
            || args.kv_cache_tokens.is_some()
            || args.name.is_some()
            || args.repo.is_some()
            || args.git_ref.is_some()
            || args.tesserax.is_some()
        {
            bail!(
                "recipe options (--profile, --knobs, --max-model-len, --slots, --kv-cache-tokens, --name, --repo, --ref, --tesserax) cannot be used with --url"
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
    let knobs = parse_bench_knobs(
        &args.knobs,
        args.max_model_len,
        args.slots,
        args.kv_cache_tokens,
        args.name.as_deref(),
    )?;

    Ok(ValidatedTarget::Recipe { target, knobs })
}

pub fn parse_bench_knobs(
    pairs: &[String],
    max_model_len: Option<u64>,
    slots: Option<u64>,
    kv_cache_tokens: Option<u64>,
    served_model_name: Option<&str>,
) -> Result<InstanceKnobs> {
    let mut out = InstanceKnobs::default();
    for raw in pairs {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((k, v)) = entry.split_once('=') else {
            bail!("invalid --knobs entry `{entry}` (expected `key=value`)");
        };
        let key = k.trim().replace('-', "_");
        let val = v.trim();
        match key.as_str() {
            "max_model_len" => {
                out.max_model_len = Some(
                    val.parse::<u64>()
                        .with_context(|| format!("invalid integer for max_model_len: `{val}`"))?,
                );
            }
            "slots" => {
                out.slots = Some(
                    val.parse::<u64>()
                        .with_context(|| format!("invalid integer for slots: `{val}`"))?,
                );
            }
            "kv_cache_tokens" => {
                out.kv_cache_tokens =
                    Some(val.parse::<u64>().with_context(|| {
                        format!("invalid integer for kv_cache_tokens: `{val}`")
                    })?);
            }
            "served_model_name" | "name" => {
                if val.is_empty() {
                    bail!("empty value for served_model_name");
                }
                out.served_model_name = Some(val.to_string());
            }
            other => {
                bail!(
                    "unknown knob `{other}` (supported: max_model_len, slots, kv_cache_tokens, served_model_name)"
                );
            }
        }
    }
    if max_model_len.is_some() {
        out.max_model_len = max_model_len;
    }
    if slots.is_some() {
        out.slots = slots;
    }
    if kv_cache_tokens.is_some() {
        out.kv_cache_tokens = kv_cache_tokens;
    }
    if let Some(name) = served_model_name {
        out.served_model_name = Some(name.to_string());
    }
    validate_knobs(&out).map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(out)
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

async fn ensure_tesserax_for_bench(paths: &Paths, explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(found) = resolve_tesserax_bin_with_override(paths, explicit) {
        return Ok(found);
    }
    if is_offline_mode() {
        bail!(
            "tesserax binary not found and KINDLING_OFFLINE is set. Install it with `kindling components import <bundle>` or pass `--tesserax <path>`."
        );
    }

    let portal_base = portal_url();
    let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
    let platform = current_platform()?;
    let backend = resolve_bench_backend();
    let version = resolve_component_channel_or_fallback(
        &client,
        &portal_base,
        COMPONENT_TESSERAX,
        "stable",
        tesserax_version(),
        release_keyring(),
    )
    .await;
    eprintln!("kindling: installing tesserax {version} ({platform})...");
    ensure_with_config(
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
            "tesserax is not installed and automatic download failed: {e}\nRun `kindling components install tesserax` or pass `--tesserax <path>`."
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

pub async fn resolve_realmark_script(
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
                "realmark component not installed and KINDLING_OFFLINE is set. Import a bundle with `kindling components import <bundle>` or pass `--realmark <path>`."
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
    let path = components::ensure(&portal_base, paths, COMPONENT_REALMARK, requested, &backend)
        .await
        .map_err(|e| {
            anyhow::anyhow!(
                "failed to ensure signed realmark component ({requested}): {e}\nRun `kindling components install realmark` or pass `--realmark <path>`."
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

pub fn build_realmark_args(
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
enum ShutdownSignal {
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

async fn wait_for_shutdown_signal() -> ShutdownSignal {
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

/// Runs `kindling bench` (or `kindling recipes bench`) and returns the desired process exit code.
pub async fn run_bench(args: BenchCliArgs) -> Result<i32> {
    let validated = validate_args(&args)?;
    let paths = Paths::resolve_cli_state_dir(args.state_dir.clone())?;
    paths.ensure_layout()?;

    let started_at = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
    let start_instant = Instant::now();
    let scratch = TempDirGuard::create("bench")?;

    let mut tesserax_child: Option<Child> = None;
    let mut tesserax_ver_str: Option<String> = None;
    let machine_probe: MachineProbe;
    let mut target_info: BenchTargetInfo;
    let is_endpoint_mode: bool;

    match validated {
        ValidatedTarget::Endpoint { base_url, model } => {
            is_endpoint_mode = true;
            machine_probe = fallback_native_probe();
            target_info = BenchTargetInfo {
                mode: "endpoint".to_string(),
                recipe: None,
                recipe_sha256: None,
                profile: None,
                knobs: None,
                model,
                base_url,
            };
        }
        ValidatedTarget::Recipe { target, knobs } => {
            is_endpoint_mode = false;
            let resolved = resolve_recipe_target(
                &paths,
                &target,
                knobs.served_model_name.as_deref(),
                args.repo.as_deref(),
                args.git_ref.as_deref(),
            )
            .await?;
            let recipe_sha = sha256_hex(resolved.recipe_toml.as_bytes());
            let tesserax_bin = ensure_tesserax_for_bench(&paths, args.tesserax.as_deref()).await?;
            tesserax_ver_str = Some(resolve_installed_tesserax_version(
                &paths,
                Some(&tesserax_bin),
            ));

            let probed =
                tokio::time::timeout(Duration::from_secs(5), probe_machine(&tesserax_bin, &paths))
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .unwrap_or_else(fallback_native_probe);
            machine_probe = probed;

            let bind_port = pick_ephemeral_port("127.0.0.1")?;
            let server_root_url = format!("http://127.0.0.1:{bind_port}");
            let api_base_url = format!("{server_root_url}/v1");

            target_info = BenchTargetInfo {
                mode: "recipe".to_string(),
                recipe: resolved.recipe_source.clone().or(Some(target.clone())),
                recipe_sha256: Some(recipe_sha),
                profile: args.profile.clone(),
                knobs: Some(knobs.clone()),
                model: resolved.model_name.clone(),
                base_url: api_base_url,
            };

            let recipe_dir = scratch.path().join("recipe");
            fs::create_dir_all(&recipe_dir)?;
            fs::write(
                recipe_dir.join("recipe.toml"),
                resolved.recipe_toml.as_bytes(),
            )?;

            let mut cmd = TokioCommand::new(&tesserax_bin);
            cmd.arg("--recipe").arg(&recipe_dir);
            if let Some(ref p) = args.profile {
                cmd.arg("--profile").arg(p);
            }
            cmd.arg("serve")
                .arg("--host")
                .arg("127.0.0.1")
                .arg("--port")
                .arg(bind_port.to_string());
            append_knob_flags(&mut cmd, &knobs);
            apply_tesserax_env(&mut cmd, &paths, None, None);
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    let report = BenchReport {
                        schema: BENCH_SCHEMA_V1.to_string(),
                        status: "failed".to_string(),
                        started_at,
                        duration_s: round_duration_s(start_instant.elapsed()),
                        environment: BenchEnvironment {
                            kindling_version: DAEMON_VERSION.to_string(),
                            tesserax_version: tesserax_ver_str,
                            realmark_version: None,
                            machine: BenchMachine::from(machine_probe),
                        },
                        target: target_info,
                        realmark: None,
                        artifacts: BenchArtifacts {
                            telemetry_path: None,
                            card_path: None,
                        },
                        error: Some(format!("failed to spawn {}: {err}", tesserax_bin.display())),
                    };
                    emit_report(&args, &report)?;
                    return Ok(1);
                }
            };

            let http = Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()?;

            let startup_outcome = tokio::select! {
                res = wait_for_tesserax_ready(&mut child, &http, &server_root_url) => {
                    res.map(|()| None)
                }
                sig = wait_for_shutdown_signal() => {
                    Ok(Some(sig))
                }
            };

            match startup_outcome {
                Ok(None) => {
                    tesserax_child = Some(child);
                }
                Ok(Some(sig)) => {
                    terminate_child(&mut child).await;
                    let report = BenchReport {
                        schema: BENCH_SCHEMA_V1.to_string(),
                        status: "failed".to_string(),
                        started_at,
                        duration_s: round_duration_s(start_instant.elapsed()),
                        environment: BenchEnvironment {
                            kindling_version: DAEMON_VERSION.to_string(),
                            tesserax_version: tesserax_ver_str,
                            realmark_version: None,
                            machine: BenchMachine::from(machine_probe),
                        },
                        target: target_info,
                        realmark: None,
                        artifacts: BenchArtifacts {
                            telemetry_path: None,
                            card_path: None,
                        },
                        error: Some(format!(
                            "{} while waiting for tesserax startup",
                            sig.description()
                        )),
                    };
                    emit_report(&args, &report)?;
                    return Ok(sig.exit_code());
                }
                Err(startup_err) => {
                    terminate_child(&mut child).await;
                    let report = BenchReport {
                        schema: BENCH_SCHEMA_V1.to_string(),
                        status: "failed".to_string(),
                        started_at,
                        duration_s: round_duration_s(start_instant.elapsed()),
                        environment: BenchEnvironment {
                            kindling_version: DAEMON_VERSION.to_string(),
                            tesserax_version: tesserax_ver_str,
                            realmark_version: None,
                            machine: BenchMachine::from(machine_probe),
                        },
                        target: target_info,
                        realmark: None,
                        artifacts: BenchArtifacts {
                            telemetry_path: None,
                            card_path: None,
                        },
                        error: Some(startup_err),
                    };
                    emit_report(&args, &report)?;
                    return Ok(1);
                }
            }
        }
    }

    let (realmark_script, mut realmark_ver_str) =
        match resolve_realmark_script(&paths, args.realmark.as_deref(), &args.realmark_version)
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(ref mut child) = tesserax_child {
                    terminate_child(child).await;
                }
                let report = BenchReport {
                    schema: BENCH_SCHEMA_V1.to_string(),
                    status: "failed".to_string(),
                    started_at,
                    duration_s: round_duration_s(start_instant.elapsed()),
                    environment: BenchEnvironment {
                        kindling_version: DAEMON_VERSION.to_string(),
                        tesserax_version: tesserax_ver_str,
                        realmark_version: None,
                        machine: BenchMachine::from(machine_probe),
                    },
                    target: target_info,
                    realmark: None,
                    artifacts: BenchArtifacts {
                        telemetry_path: None,
                        card_path: None,
                    },
                    error: Some(err.to_string()),
                };
                emit_report(&args, &report)?;
                return Ok(1);
            }
        };

    let telemetry_path = if let Some(ref out_tel) = args.telemetry_out {
        if let Some(parent) = out_tel.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        out_tel.clone()
    } else {
        scratch.path().join("telemetry.json")
    };
    let summary_path = scratch.path().join("summary.json");

    let realmark_cli_args = build_realmark_args(
        &args,
        &target_info.base_url,
        &target_info.model,
        &telemetry_path,
        &summary_path,
        is_endpoint_mode,
    );

    let mut rm_cmd = TokioCommand::new(&args.python);
    rm_cmd.arg(&realmark_script).args(&realmark_cli_args);
    rm_cmd.stdin(Stdio::null());
    if args.json {
        // Route any stray Realmark stdout to stderr so kindling stdout stays strictly JSON.
        rm_cmd.stdout(Stdio::piped()).stderr(Stdio::inherit());
    } else {
        rm_cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
    }
    rm_cmd.kill_on_drop(true);

    let spawn_res = rm_cmd.spawn();
    let mut rm_child = match spawn_res {
        Ok(c) => c,
        Err(err) => {
            if let Some(ref mut child) = tesserax_child {
                terminate_child(child).await;
            }
            let msg = if err.kind() == std::io::ErrorKind::NotFound {
                format!(
                    "Python interpreter `{}` not found (install Python 3 or pass --python <path>)",
                    args.python.display()
                )
            } else {
                format!(
                    "failed to spawn `{}` {}: {err}",
                    args.python.display(),
                    realmark_script.display()
                )
            };
            let report = BenchReport {
                schema: BENCH_SCHEMA_V1.to_string(),
                status: "failed".to_string(),
                started_at,
                duration_s: round_duration_s(start_instant.elapsed()),
                environment: BenchEnvironment {
                    kindling_version: DAEMON_VERSION.to_string(),
                    tesserax_version: tesserax_ver_str,
                    realmark_version: realmark_ver_str,
                    machine: BenchMachine::from(machine_probe),
                },
                target: target_info,
                realmark: None,
                artifacts: BenchArtifacts {
                    telemetry_path: None,
                    card_path: None,
                },
                error: Some(msg),
            };
            emit_report(&args, &report)?;
            return Ok(1);
        }
    };

    let stdout_forwarder = rm_child.stdout.take().map(|mut child_stdout| {
        tokio::spawn(async move {
            use std::io::Write as _;
            use tokio::io::AsyncReadExt as _;
            let mut buf = [0u8; 4096];
            while let Ok(n) = child_stdout.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                let mut err = std::io::stderr().lock();
                let _ = err.write_all(&buf[..n]);
                let _ = err.flush();
            }
        })
    });

    let mut signal_hit: Option<ShutdownSignal> = None;
    let realmark_exit_code: Option<i32> = tokio::select! {
        status_res = rm_child.wait() => {
            match status_res {
                Ok(status) => status.code().or(Some(1)),
                Err(_) => Some(1),
            }
        }
        sig = wait_for_shutdown_signal() => {
            signal_hit = Some(sig);
            forward_signal_to_child(&rm_child, sig);
            match tokio::time::timeout(Duration::from_secs(5), rm_child.wait()).await {
                Ok(Ok(status)) => status.code(),
                _ => {
                    let _ = rm_child.kill().await;
                    let _ = rm_child.wait().await;
                    None
                }
            }
        }
    };

    if let Some(handle) = stdout_forwarder {
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    // Check if tesserax crashed early before terminating it.
    let mut tesserax_early_exit: Option<String> = None;
    if let Some(ref mut child) = tesserax_child {
        if let Ok(Some(status)) = child.try_wait() {
            tesserax_early_exit = Some(format!("tesserax exited unexpectedly ({status})"));
        }
        terminate_child(child).await;
    }

    // Parse summary JSON written by Realmark (if present).
    let mut summary_parse_err: Option<String> = None;
    let summary_json: Option<Value> = if summary_path.is_file() {
        match fs::read_to_string(&summary_path) {
            Ok(raw) => match serde_json::from_str::<Value>(&raw) {
                Ok(val) => Some(val),
                Err(err) => {
                    summary_parse_err =
                        Some(format!("failed to parse realmark summary JSON: {err}"));
                    None
                }
            },
            Err(err) => {
                summary_parse_err = Some(format!("failed to read realmark summary JSON: {err}"));
                None
            }
        }
    } else {
        None
    };

    if realmark_ver_str.is_none() {
        realmark_ver_str = summary_json
            .as_ref()
            .and_then(|v| v.get("benchmark_version"))
            .and_then(|s| s.as_str())
            .map(str::to_string)
            .or_else(|| Some("custom".to_string()));
    }

    let persisted_telemetry = args.telemetry_out.as_ref().filter(|p| p.is_file()).cloned();

    let mut persisted_card: Option<PathBuf> = None;
    if let Some(ref card_dest) = args.card_out
        && let Some(card_src) = find_rendered_card_source(summary_json.as_ref(), &telemetry_path)
    {
        if card_src != *card_dest {
            let card_bytes = fs::read(&card_src)
                .with_context(|| format!("failed to read rendered card {}", card_src.display()))?;
            write_atomic(card_dest, &card_bytes, false)
                .with_context(|| format!("failed to write card output {}", card_dest.display()))?;
        }
        persisted_card = Some(card_dest.clone());
    }

    // Update target.base_url if empty (never empty in practice, keeps struct clean).
    if target_info.model.is_empty()
        && let Some(m) = summary_json
            .as_ref()
            .and_then(|v| v.get("model"))
            .and_then(|s| s.as_str())
    {
        target_info.model = m.to_string();
    }

    let (status, error, exit_code) = evaluate_bench_outcome(
        realmark_exit_code,
        signal_hit,
        summary_json.as_ref(),
        summary_parse_err.as_deref(),
        tesserax_early_exit.as_deref(),
    );

    let report = BenchReport {
        schema: BENCH_SCHEMA_V1.to_string(),
        status,
        started_at,
        duration_s: round_duration_s(start_instant.elapsed()),
        environment: BenchEnvironment {
            kindling_version: DAEMON_VERSION.to_string(),
            tesserax_version: tesserax_ver_str,
            realmark_version: realmark_ver_str,
            machine: BenchMachine::from(machine_probe),
        },
        target: target_info,
        realmark: summary_json,
        artifacts: BenchArtifacts {
            telemetry_path: persisted_telemetry,
            card_path: persisted_card,
        },
        error,
    };

    emit_report(&args, &report)?;
    Ok(exit_code)
}

#[cfg(unix)]
fn forward_signal_to_child(child: &Child, sig: ShutdownSignal) {
    if let Some(pid) = child.id() {
        let nix_sig = match sig {
            ShutdownSignal::Interrupt => nix::sys::signal::Signal::SIGINT,
            ShutdownSignal::Terminate => nix::sys::signal::Signal::SIGTERM,
        };
        let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), nix_sig);
    }
}

// Windows has no SIGINT/SIGTERM for console-less children: any signal is a stop.
#[cfg(not(unix))]
fn forward_signal_to_child(child: &Child, _sig: ShutdownSignal) {
    if let Some(pid) = child.id() {
        let _ = crate::osproc::terminate_pid(pid);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use serde_json::json;

    #[derive(Parser)]
    struct TestBenchCli {
        #[command(flatten)]
        bench: BenchCliArgs,
    }

    #[test]
    fn validates_mutually_exclusive_target_modes_and_flags() {
        // Neither target nor --url fails validation.
        let empty = TestBenchCli::try_parse_from(["bench"]).unwrap().bench;
        assert!(validate_args(&empty).is_err());

        // Both target and --url fails clap parsing.
        assert!(
            TestBenchCli::try_parse_from([
                "bench",
                "./recipe.toml",
                "--url",
                "http://127.0.0.1:8080/v1",
                "--model",
                "demo"
            ])
            .is_err()
        );

        // Endpoint mode without --model fails validation.
        let no_model = TestBenchCli::try_parse_from(["bench", "--url", "http://127.0.0.1:8080/v1"])
            .unwrap()
            .bench;
        assert!(validate_args(&no_model).is_err());

        // Endpoint mode with recipe-only flag fails validation.
        let bad_mix = TestBenchCli::try_parse_from([
            "bench",
            "--url",
            "http://127.0.0.1:8080/v1",
            "--model",
            "demo",
            "--slots",
            "4",
        ])
        .unwrap()
        .bench;
        assert!(validate_args(&bad_mix).is_err());

        // Valid endpoint mode normalizes trailing slash.
        let ok_ep = TestBenchCli::try_parse_from([
            "bench",
            "--url",
            "http://127.0.0.1:8080/v1/",
            "--model",
            "demo-model",
            "--lanes",
            "1,2,4",
            "--extra-body",
            r#"{"top_p":0.95}"#,
        ])
        .unwrap()
        .bench;
        match validate_args(&ok_ep).unwrap() {
            ValidatedTarget::Endpoint { base_url, model } => {
                assert_eq!(base_url, "http://127.0.0.1:8080/v1");
                assert_eq!(model, "demo-model");
            }
            _ => panic!("expected Endpoint mode"),
        }

        // Duplicate lane fails.
        let dup_lanes = TestBenchCli::try_parse_from([
            "bench",
            "--url",
            "http://127.0.0.1:8080/v1",
            "--model",
            "demo",
            "--lanes",
            "1,2,1",
        ])
        .unwrap()
        .bench;
        assert!(validate_args(&dup_lanes).is_err());

        // Non-object extra-body fails.
        let bad_extra = TestBenchCli::try_parse_from([
            "bench",
            "--url",
            "http://127.0.0.1:8080/v1",
            "--model",
            "demo",
            "--extra-body",
            "[1,2]",
        ])
        .unwrap()
        .bench;
        assert!(validate_args(&bad_extra).is_err());
    }

    #[test]
    fn build_realmark_args_formats_lanes_json_mode_and_passthrough() {
        let parsed = TestBenchCli::try_parse_from([
            "bench",
            "--url",
            "http://127.0.0.1:8080/v1",
            "--model",
            "qwen3",
            "--api-key-env",
            "MY_API_KEY",
            "--probe",
            "--lanes",
            "1,2,4",
            "--tasks",
            "2",
            "--repeats",
            "1",
            "--warmup-tasks",
            "1",
            "--history-words",
            "0",
            "--context-window",
            "32768",
            "--max-server-context",
            "65536",
            "--extra-body",
            r#"{"temperature":0.2}"#,
            "--strict",
            "--timeout",
            "45",
            "--json",
            "--realmark-arg",
            "--seed",
            "--realmark-arg",
            "99",
        ])
        .unwrap()
        .bench;

        let argv = build_realmark_args(
            &parsed,
            "http://127.0.0.1:8080/v1",
            "qwen3",
            Path::new("/tmp/tel.json"),
            Path::new("/tmp/sum.json"),
            true,
        );
        assert_eq!(
            argv,
            vec![
                "--base-url",
                "http://127.0.0.1:8080/v1",
                "--model",
                "qwen3",
                "--output",
                "/tmp/tel.json",
                "--summary-output",
                "/tmp/sum.json",
                "--api-key-env",
                "MY_API_KEY",
                "--probe",
                "--lanes",
                "1",
                "2",
                "4",
                "--tasks",
                "2",
                "--repeats",
                "1",
                "--warmup-tasks",
                "1",
                "--history-words",
                "0",
                "--context-window",
                "32768",
                "--max-server-context",
                "65536",
                "--extra-body",
                r#"{"temperature":0.2}"#,
                "--strict",
                "--timeout",
                "45",
                "--ui",
                "plain",
                "--color",
                "never",
                "--quiet",
                "--seed",
                "99",
            ]
        );
    }

    #[test]
    fn evaluate_bench_outcome_handles_ok_partial_failed_and_signals() {
        let ok_sum = json!({"schema": "ripal-summary-v1", "status": "ok", "suite_complete": true});
        assert_eq!(
            evaluate_bench_outcome(Some(0), None, Some(&ok_sum), None, None),
            ("ok".to_string(), None, 0)
        );

        let partial_sum = json!({
            "schema": "ripal-summary-v1",
            "status": "partial",
            "suite_complete": false,
            "termination_reason": "server overload"
        });
        let (st, err, code) = evaluate_bench_outcome(Some(2), None, Some(&partial_sum), None, None);
        assert_eq!(st, "partial");
        assert_eq!(code, 2);
        assert!(err.unwrap().contains("server overload"));

        // Non-zero exit even if summary claims ok -> failed, non-zero exit.
        let (st, _, code) = evaluate_bench_outcome(Some(1), None, Some(&ok_sum), None, None);
        assert_eq!(st, "failed");
        assert_eq!(code, 1);

        // Missing summary -> failed, non-zero exit.
        let (st, err, code) = evaluate_bench_outcome(Some(0), None, None, None, None);
        assert_eq!(st, "failed");
        assert_eq!(code, 1);
        assert!(err.unwrap().contains("summary JSON"));

        // Signal with partial summary -> partial + signal exit code.
        let (st, _, code) = evaluate_bench_outcome(
            None,
            Some(ShutdownSignal::Interrupt),
            Some(&partial_sum),
            None,
            None,
        );
        assert_eq!(st, "partial");
        assert_eq!(code, 130);
    }
}

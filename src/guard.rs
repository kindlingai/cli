use crate::donate::DonateManager;
use crate::loader::loader_model_name;
use crate::machine::{MachineProbe, P2pEnv, apply_tesserax_env, probe_machine};
use crate::paths::{InstallMode, Paths};
use crate::proto::{
    ClusterSpec, DesiredInstance, InstanceKnobs, InstanceReason, MentatClusterSpec,
};
use crate::recipe::validate_recipe;
use crate::supervisor::Supervisor;
use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::watch;

pub const GIB: u64 = 1u64 << 30;
pub const DISK_HEADROOM_BYTES: u64 = 5 * GIB;
pub const CGROUP_EXTRA_BYTES: u64 = 2 * GIB;
pub const INSTANCE_OOM_SCORE_ADJ: i32 = 800;
pub const DONATE_OOM_SCORE_ADJ: i32 = 900;
pub const METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES: u64 = 512 * (1u64 << 20);
pub const WATCHDOG_INTERVAL: Duration = Duration::from_secs(2);
pub const WATCHDOG_SAMPLES: u32 = 3;
pub const WATCHDOG_STOP_GRACE: Duration = Duration::from_secs(10);
pub const WEIGHTS_SCAN_INTERVAL: Duration = Duration::from_secs(300);

pub trait MemoryReader: Send + Sync {
    fn host_available_bytes(&self) -> u64;
}

pub struct SysinfoMemoryReader;

impl MemoryReader for SysinfoMemoryReader {
    fn host_available_bytes(&self) -> u64 {
        crate::machine::host_available_bytes()
    }
}

pub trait DiskReader: Send + Sync {
    fn disk_free_bytes(&self, path: &Path) -> u64;
}

pub struct StatvfsDiskReader;

impl DiskReader for StatvfsDiskReader {
    fn disk_free_bytes(&self, path: &Path) -> u64 {
        crate::machine::disk_free_bytes(path)
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct TesseraxSizeDevice {
    #[serde(default)]
    pub backend: String,
    #[serde(default)]
    pub total: u64,
    #[serde(default)]
    pub free: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct TesseraxSizeHost {
    #[serde(default)]
    pub total: u64,
    #[serde(default)]
    pub available: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TesseraxSizeOutput {
    pub need: u64,
    #[serde(default)]
    pub fits: bool,
    #[serde(default)]
    pub headroom: i64,
    #[serde(default)]
    pub device: TesseraxSizeDevice,
    #[serde(default)]
    pub host: TesseraxSizeHost,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveFetchSample {
    pub repo: Option<String>,
    pub done: Option<u64>,
    pub total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionFailure {
    pub reason: InstanceReason,
    pub detail: String,
    pub need_bytes: Option<u64>,
}

impl std::fmt::Display for AdmissionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for AdmissionFailure {}

/// Appends the daemon-managed knob flags to a `tesserax` `size` or `serve` command.
pub fn append_knob_flags(cmd: &mut Command, knobs: &InstanceKnobs) {
    cmd.args(knob_args(knobs));
}

/// Adds `--recipe <dir>` and, when set, `--profile <name>` (both lead the verb).
pub fn append_recipe_args(cmd: &mut Command, dir: &Path, profile: Option<&str>) {
    cmd.arg("--recipe").arg(dir);
    if let Some(p) = profile {
        cmd.arg("--profile").arg(p);
    }
}

pub fn knob_args(knobs: &InstanceKnobs) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(max_len) = knobs.max_model_len {
        args.extend(["--max-model-len".into(), max_len.to_string()]);
    }
    if let Some(slots) = knobs.slots {
        args.extend(["--slots".into(), slots.to_string()]);
    }
    if let Some(name) = &knobs.served_model_name {
        args.extend(["--served-model-name".into(), name.clone()]);
    }
    if let Some(kv) = knobs.kv_cache_tokens {
        args.extend(["--kv-cache-tokens".into(), kv.to_string()]);
    }
    if let Some(effort) = &knobs.default_reasoning_effort {
        args.extend(["--default-reasoning-effort".into(), effort.clone()]);
    }
    args
}

pub fn mentat_cluster_args(
    addr: &str,
    group: &str,
    ranks: u32,
    head: &str,
    shape: &str,
    peer_port: u16,
) -> Vec<String> {
    let mut args = vec![
        "--mentat".into(),
        addr.into(),
        "--group".into(),
        group.into(),
        "--ranks".into(),
        ranks.to_string(),
    ];
    for (flag, value) in [("--head", head.trim()), ("--mentat-shape", shape.trim())] {
        if !value.is_empty() {
            args.extend([flag.into(), value.into()]);
        }
    }
    if peer_port > 0 {
        args.extend(["--peer-port".into(), peer_port.to_string()]);
    }
    args
}

/// Minimum `tesserax` version that supports native `--mentat` cluster convergence.
pub const MIN_TESSERAX_MENTAT_VERSION: &str = "0.6.12";

/// Returns true if `tesserax_version` is `>= 0.6.12` (the first release with native `--mentat`).
pub fn tesserax_supports_mentat(tesserax_version: &str) -> bool {
    let clean = tesserax_version.trim().trim_start_matches('v');
    let Ok(cur) = semver::Version::parse(clean) else {
        return false;
    };
    let Ok(min) = semver::Version::parse(MIN_TESSERAX_MENTAT_VERSION) else {
        return false;
    };
    cur >= min
}

/// First `tesserax` release whose `serve --task live` and `size` accept a live recipe.
pub const MIN_TESSERAX_LIVE_VERSION: &str = "0.8.0";

/// Returns true if `tesserax_version` is `>= 0.8.0`. The compiled-in `TESSERAX_VERSION` is never
/// bumped past what a release ships, so the installed runtime decides.
pub fn tesserax_supports_live(tesserax_version: &str) -> bool {
    let clean = tesserax_version.trim().trim_start_matches('v');
    let (Ok(cur), Ok(min)) = (
        semver::Version::parse(clean),
        semver::Version::parse(MIN_TESSERAX_LIVE_VERSION),
    ) else {
        return false;
    };
    cur >= min
}

/// Returns `Some((mentat_spec, control_addr))` when the cluster should launch using
/// `tesserax serve --mentat` instead of static `--rank`/`--peers`.
pub fn should_use_mentat_cluster<'a>(
    cluster: &'a ClusterSpec,
    mentat_control_addr: Option<&'a str>,
    tesserax_version: &str,
) -> Option<(&'a MentatClusterSpec, &'a str)> {
    let spec = cluster.mentat.as_ref()?;
    let addr = mentat_control_addr
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    if !tesserax_supports_mentat(tesserax_version) {
        return None;
    }
    Some((spec, addr))
}

/// Appends multi-node cluster rank flags to a `tesserax` `size` or `serve` command.
/// Uses `--mentat <addr> --group <group> --ranks <ranks>` (plus optional `--head`,
/// `--mentat-shape`, `--peer-port`) when `cluster.mentat` is present, Mentat is running,
/// and `tesserax >= 0.6.12`; otherwise falls back to static `--rank`/`--peers`/`--verbs`.
pub fn append_cluster_flags(
    cmd: &mut Command,
    cluster: &ClusterSpec,
    mentat_control_addr: Option<&str>,
    tesserax_version: &str,
) {
    if let Some((mentat, addr)) =
        should_use_mentat_cluster(cluster, mentat_control_addr, tesserax_version)
    {
        cmd.args(mentat_cluster_args(
            addr,
            &mentat.group,
            mentat.ranks,
            mentat.head.as_deref().unwrap_or_default(),
            mentat.shape.as_deref().unwrap_or_default(),
            mentat.peer_port.unwrap_or_default(),
        ));
        return;
    }

    cmd.arg("--rank").arg(cluster.rank.to_string());
    cmd.arg("--peers").arg(cluster.peers.join(","));
    if !cluster.verbs.is_empty() {
        cmd.arg("--verbs").arg(cluster.verbs.join(","));
    }
}

pub fn parse_size_json(stdout: &str) -> Result<TesseraxSizeOutput> {
    let line = stdout
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .context("tesserax size produced empty stdout")?;
    serde_json::from_str(line).context("failed to parse tesserax size JSON")
}

#[allow(clippy::too_many_arguments)]
pub async fn probe_size(
    tesserax_bin: &Path,
    paths: &Paths,
    instance_dir: &Path,
    profile: Option<&str>,
    knobs: &InstanceKnobs,
    cluster: Option<&ClusterSpec>,
    mentat_control_addr: Option<&str>,
    tesserax_version: &str,
    budget_bytes: Option<u64>,
) -> Result<TesseraxSizeOutput> {
    let mut cmd = Command::new(tesserax_bin);
    append_recipe_args(&mut cmd, instance_dir, profile);
    cmd.arg("size");
    append_knob_flags(&mut cmd, knobs);
    if let Some(c) = cluster {
        append_cluster_flags(&mut cmd, c, mentat_control_addr, tesserax_version);
    }
    apply_tesserax_env(
        &mut cmd,
        paths,
        budget_bytes,
        None,
        P2pEnv::from_paths(paths, false, false),
    );

    let output = cmd
        .output()
        .await
        .with_context(|| format!("failed to run {} size", tesserax_bin.display()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let snippet: String = stderr.trim().chars().take(300).collect();
        if snippet.is_empty() {
            anyhow::bail!("tesserax size exited with status {}", output.status);
        }
        anyhow::bail!(
            "tesserax size exited with status {}: {}",
            output.status,
            snippet
        );
    }

    let stdout =
        String::from_utf8(output.stdout).context("tesserax size output was not valid UTF-8")?;
    parse_size_json(&stdout)
}

/// Admission check (a): active budgets + new budget + headroom <= total device memory.
pub fn budget_fits(
    active_budget_sum: u64,
    budget_bytes: u64,
    headroom_bytes: u64,
    total_bytes: u64,
) -> bool {
    active_budget_sum
        .saturating_add(budget_bytes)
        .saturating_add(headroom_bytes)
        <= total_bytes
}

/// Additional headroom to enforce inside `device_memory_bytes`.
/// On Apple Silicon Metal, `device_memory_bytes` (`recommendedMaxWorkingSetSize`)
/// already excludes macOS's reserved OS memory (`host_memory_bytes - device_memory_bytes`),
/// so subtract that built-in OS reserve instead of double-counting headroom.
pub fn effective_headroom_bytes(headroom_bytes: u64, probe: &MachineProbe) -> u64 {
    if probe.inventory.backend == "metal" {
        let os_reserved = probe
            .inventory
            .host_memory_bytes
            .saturating_sub(probe.inventory.device_memory_bytes);
        headroom_bytes.saturating_sub(os_reserved)
    } else {
        headroom_bytes
    }
}

/// Effective live free memory used for admission check (c), following `tesserax size` conventions:
/// - `shares_host_memory && backend != "metal"`: `min(device_free_bytes, host_available_bytes)`
///   (falling back to `host_available_bytes` if `device_free_bytes` is `None`).
/// - `shares_host_memory && backend == "metal"`: `device_free_bytes.unwrap_or(host_available_bytes)`.
/// - Discrete GPU: `device_free_bytes.unwrap_or(device_memory_bytes)`.
pub fn effective_free_bytes(probe: &MachineProbe) -> u64 {
    if probe.inventory.shares_host_memory && probe.inventory.backend != "metal" {
        match probe.device_free_bytes {
            Some(df) => df.min(probe.host_available_bytes),
            None => probe.host_available_bytes,
        }
    } else if probe.inventory.shares_host_memory {
        probe
            .device_free_bytes
            .unwrap_or(probe.host_available_bytes)
    } else {
        probe
            .device_free_bytes
            .unwrap_or(probe.inventory.device_memory_bytes)
    }
}

/// Admission check (c): `need + headroom_bytes <= effective_free_bytes(probe)`.
pub fn live_free_fits(need: u64, headroom_bytes: u64, probe: &MachineProbe) -> bool {
    need.saturating_add(headroom_bytes) <= effective_free_bytes(probe)
}

/// Metal-aware admission check (c) aligned with `tessera/frontend/command/src/size.rs`:
/// - On `metal`, `tesserax machine` clamps `device_free_gb` to `host_available_gb`, which omits
///   reclaimable macOS file cache / purgeable pages. `tesserax size` instead uses Metal's
///   unclamped `device.free` (`recommendedMaxWorkingSetSize - currentAllocatedSize`), which
///   already excludes macOS's OS headroom. Subtract `active_budget_sum` for already-active
///   instances plus any `effective_headroom_bytes` beyond macOS's built-in reserve.
/// - On CUDA/ROCm, enforce strict `need + headroom_bytes <= effective_free_bytes(probe)`.
pub fn live_free_fits_for_admission(
    need: u64,
    headroom_bytes: u64,
    active_budget_sum: u64,
    size_out: &TesseraxSizeOutput,
    probe: &MachineProbe,
) -> (bool, u64, u64) {
    let eff_headroom = effective_headroom_bytes(headroom_bytes, probe);
    let eff_free = if probe.inventory.backend == "metal" {
        let metal_free = size_out
            .device
            .free
            .unwrap_or(probe.inventory.device_memory_bytes);
        metal_free.saturating_sub(active_budget_sum)
    } else {
        effective_free_bytes(probe)
    };
    let fits = need.saturating_add(eff_headroom) <= eff_free;
    (fits, eff_free, eff_headroom)
}

/// Returns true when any numeric sizing knob is explicitly overridden by the user.
pub fn has_numeric_knob_override(knobs: &InstanceKnobs) -> bool {
    knobs.max_model_len.is_some() || knobs.slots.is_some() || knobs.kv_cache_tokens.is_some()
}

/// Evaluates admission rules (b) and (c) against a probed `tesserax size` result.
/// When a numeric knob is explicitly overridden and `size_out.need > budget_bytes`,
/// admission checks whether `size_out.need` still fits total device capacity and live free
/// memory instead of immediately rejecting with `BudgetExceeded`.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_size_admission(
    knobs: &InstanceKnobs,
    budget_bytes: u64,
    active_budget_sum: u64,
    headroom_bytes: u64,
    total_bytes: u64,
    size_out: &TesseraxSizeOutput,
    fresh_probe: &MachineProbe,
) -> std::result::Result<Option<u64>, AdmissionFailure> {
    let eff_headroom = effective_headroom_bytes(headroom_bytes, fresh_probe);

    if size_out.need > budget_bytes {
        if has_numeric_knob_override(knobs) {
            if !budget_fits(active_budget_sum, size_out.need, eff_headroom, total_bytes) {
                let detail = format!(
                    "rule(b) knob-adjusted need exceeds total capacity: backend={} need={} budget={} active={} headroom={} effective_headroom={} total={} device_free={:?} size_device_free={:?} host_available={}",
                    fresh_probe.inventory.backend,
                    size_out.need,
                    budget_bytes,
                    active_budget_sum,
                    headroom_bytes,
                    eff_headroom,
                    total_bytes,
                    fresh_probe.device_free_bytes,
                    size_out.device.free,
                    fresh_probe.host_available_bytes,
                );
                return Err(AdmissionFailure {
                    reason: InstanceReason::NoFit,
                    detail,
                    need_bytes: Some(size_out.need),
                });
            }
        } else {
            let detail = format!(
                "rule(b) need exceeds budget: backend={} need={} budget={} active={} headroom={} effective_headroom={} total={} device_free={:?} size_device_free={:?} host_available={}",
                fresh_probe.inventory.backend,
                size_out.need,
                budget_bytes,
                active_budget_sum,
                headroom_bytes,
                eff_headroom,
                total_bytes,
                fresh_probe.device_free_bytes,
                size_out.device.free,
                fresh_probe.host_available_bytes,
            );
            return Err(AdmissionFailure {
                reason: InstanceReason::BudgetExceeded,
                detail,
                need_bytes: Some(size_out.need),
            });
        }
    }

    let (fits, eff_free, eff_headroom) = live_free_fits_for_admission(
        size_out.need,
        headroom_bytes,
        active_budget_sum,
        size_out,
        fresh_probe,
    );
    if !fits {
        let detail = format!(
            "rule(c) live free failed: backend={} need={} budget={} active={} headroom={} effective_headroom={} effective_free={} total={} device_free={:?} size_device_free={:?} host_available={}",
            fresh_probe.inventory.backend,
            size_out.need,
            budget_bytes,
            active_budget_sum,
            headroom_bytes,
            eff_headroom,
            eff_free,
            total_bytes,
            fresh_probe.device_free_bytes,
            size_out.device.free,
            fresh_probe.host_available_bytes,
        );
        return Err(AdmissionFailure {
            reason: InstanceReason::NoFit,
            detail,
            need_bytes: Some(size_out.need),
        });
    }

    Ok(Some(size_out.need))
}

/// Runs all three admission checks (a), (b), (c) before `fetch`.
/// Returns `Ok(Some(need_bytes))` from `tesserax size` on success, or an `AdmissionFailure`
/// carrying `need_bytes` when `tesserax size` ran before refusal.
#[allow(clippy::too_many_arguments)]
pub async fn check_admission(
    tesserax_bin: &Path,
    paths: &Paths,
    instance_dir: &Path,
    profile: Option<&str>,
    knobs: &InstanceKnobs,
    cluster: Option<&ClusterSpec>,
    mentat_control_addr: Option<&str>,
    tesserax_version: &str,
    budget_bytes: u64,
    active_budget_sum: u64,
    headroom_bytes: u64,
    total_bytes: u64,
) -> std::result::Result<Option<u64>, AdmissionFailure> {
    let fresh_probe = probe_machine(tesserax_bin, paths).await.map_err(|err| {
        let detail = format!("tesserax machine probe failed: {err}");
        AdmissionFailure {
            reason: InstanceReason::NoFit,
            detail,
            need_bytes: None,
        }
    })?;

    let eff_headroom = effective_headroom_bytes(headroom_bytes, &fresh_probe);
    if !budget_fits(active_budget_sum, budget_bytes, eff_headroom, total_bytes) {
        let detail = format!(
            "rule(a) budget sum failed: backend={} active={} budget={} headroom={} effective_headroom={} total={} host_total={} device_free={:?} host_available={}",
            fresh_probe.inventory.backend,
            active_budget_sum,
            budget_bytes,
            headroom_bytes,
            eff_headroom,
            total_bytes,
            fresh_probe.inventory.host_memory_bytes,
            fresh_probe.device_free_bytes,
            fresh_probe.host_available_bytes,
        );
        return Err(AdmissionFailure {
            reason: InstanceReason::NoFit,
            detail,
            need_bytes: None,
        });
    }

    let size_out = probe_size(
        tesserax_bin,
        paths,
        instance_dir,
        profile,
        knobs,
        cluster,
        mentat_control_addr,
        tesserax_version,
        Some(budget_bytes),
    )
    .await
    .map_err(|err| {
        let detail = format!(
            "rule(b) tesserax size failed: backend={} budget={} err={err}",
            fresh_probe.inventory.backend, budget_bytes
        );
        AdmissionFailure {
            reason: InstanceReason::NoFit,
            detail,
            need_bytes: None,
        }
    })?;

    evaluate_size_admission(
        knobs,
        budget_bytes,
        active_budget_sum,
        headroom_bytes,
        total_bytes,
        &size_out,
        &fresh_probe,
    )
}

/// Returns true if every referenced `owner/name` repo is already cached under
/// `<state>/recipes/hf/<owner>/<name>` with at least one entry.
pub fn all_repos_cached(paths: &Paths, repos: &[String]) -> bool {
    if repos.is_empty() {
        return true;
    }
    let hf_root = paths.recipes_hf_dir();
    repos.iter().all(|repo| {
        let Some((owner, name)) = split_valid_weight_repo(repo) else {
            return false;
        };
        let repo_dir = hf_root.join(owner).join(name);
        fs::read_dir(&repo_dir)
            .ok()
            .and_then(|mut it| it.next())
            .is_some()
    })
}

/// Checks whether enough disk space is free before `fetch` (`disk_bytes + 5 GiB`).
/// When `disk_bytes == 0` (unknown pre-fetch size, e.g. gated repo), skips the static pre-fetch
/// refusal so live disk verification runs once `tesserax fetch` reports download size.
pub fn check_disk_space(
    paths: &Paths,
    repos: &[String],
    disk_bytes: u64,
    disk_reader: &dyn DiskReader,
) -> std::result::Result<(), String> {
    if disk_bytes == 0 {
        return Ok(());
    }
    if all_repos_cached(paths, repos) {
        return Ok(());
    }
    let free = disk_reader.disk_free_bytes(paths.root());
    let required = disk_bytes.saturating_add(DISK_HEADROOM_BYTES);
    if free < required {
        return Err(format!(
            "disk free ({free} bytes) below required ({required} bytes = {disk_bytes} + 5 GiB)"
        ));
    }
    Ok(())
}

/// Checks live disk headroom during `tesserax fetch`: `disk_free >= remaining_bytes + 5 GiB`.
pub fn check_live_disk_space(
    paths: &Paths,
    remaining_bytes: u64,
    disk_reader: &dyn DiskReader,
) -> std::result::Result<(), String> {
    let free = disk_reader.disk_free_bytes(paths.root());
    let required = remaining_bytes.saturating_add(DISK_HEADROOM_BYTES);
    if free < required {
        return Err(format!(
            "live disk free ({free} bytes) below required ({required} bytes = {remaining_bytes} remaining + 5 GiB)"
        ));
    }
    Ok(())
}

/// Strips ANSI CSI escape sequences (`ESC [ ... <final>`) from a terminal progress line.
fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else if c != '\r' {
            out.push(c);
        }
    }
    out
}

fn parse_byte_amount(num_str: &str, unit_str: &str) -> Option<u64> {
    let val: f64 = num_str.trim().parse().ok()?;
    if !val.is_finite() || val < 0.0 {
        return None;
    }
    let unit = unit_str
        .trim()
        .trim_end_matches(|c: char| !c.is_ascii_alphabetic());
    let mult: f64 = match unit.to_ascii_lowercase().as_str() {
        "b" | "byte" | "bytes" => 1.0,
        "kb" => 1_000.0,
        "mb" => 1_000_000.0,
        "gb" => 1_000_000_000.0,
        "tb" => 1_000_000_000_000.0,
        "kib" => 1024.0,
        "mib" => (1u64 << 20) as f64,
        "gib" => (1u64 << 30) as f64,
        "tib" => (1u64 << 40) as f64,
        _ => return None,
    };
    let scaled = val * mult;
    if !scaled.is_finite() || scaled > u64::MAX as f64 {
        return None;
    }
    Some(scaled.round() as u64)
}

fn parse_kv_u64(line: &str, keys: &[&str]) -> Option<u64> {
    for token in line.split_whitespace() {
        let trimmed = token.trim_matches(|c: char| matches!(c, ',' | ';' | '(' | ')' | ':'));
        for key in keys {
            if let Some(val) = trimmed.strip_prefix(key)
                && let Ok(n) = val.parse::<u64>()
            {
                return Some(n);
            }
        }
    }
    None
}

/// Parses a `tesserax fetch` stdout/stderr line for a live download total (and optional done bytes).
/// Supports:
/// - `tesserax` progress bar / `Event::amount()`: `download <repo> 0.0 B/24.2 GB 0%`
/// - Explicit byte lines: `download <repo>: 24159191040 bytes` or `download <repo> 0/24159191040 bytes`
/// - Key-value lines: `download <repo> total_bytes=24159191040` / `total=24159191040`
/// - JSON progress lines: `{"repo":"owner/name","done":0,"total":24159191040}`
pub fn parse_fetch_progress_line(raw: &str) -> Option<LiveFetchSample> {
    let clean = strip_ansi(raw);
    let line = clean.trim();
    if line.is_empty() {
        return None;
    }

    // 1. JSON progress object.
    if line.starts_with('{')
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(line)
    {
        let total = val
            .get("total")
            .or_else(|| val.get("total_bytes"))
            .and_then(|v| v.as_u64())
            .filter(|&t| t > 0)?;
        let done = val
            .get("done")
            .or_else(|| val.get("done_bytes"))
            .and_then(|v| v.as_u64());
        let repo = val
            .get("repo")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        return Some(LiveFetchSample { repo, done, total });
    }

    // Ignore nested child file steps (`download owner/repo > file.safetensors ...`) so a single
    // file's size never overwrites the whole-repository download total.
    if line.contains(" > ") {
        return None;
    }

    let repo = line.strip_prefix("download ").and_then(|rest| {
        let first = rest.split_whitespace().next()?.trim_end_matches(':');
        first.contains('/').then(|| first.to_string())
    });

    // 2. Key-value `total_bytes=<N>` / `total=<N>`.
    if let Some(total) = parse_kv_u64(line, &["total_bytes=", "total="]).filter(|&t| t > 0) {
        let done = parse_kv_u64(line, &["done_bytes=", "done="]);
        return Some(LiveFetchSample { repo, done, total });
    }

    // 3. `download <repo> ...` amount format.
    let rest = line.strip_prefix("download ")?;
    let after_repo = match rest.split_once(char::is_whitespace) {
        Some((_, tail)) => tail.trim(),
        None => return None,
    };
    if after_repo.is_empty() {
        return None;
    }

    // `<done> <unit>/<total> <unit>` or `<done>/<total> <unit>`.
    if let Some((lhs, rhs)) = after_repo.split_once('/') {
        let rhs_tokens: Vec<&str> = rhs.split_whitespace().collect();
        if rhs_tokens.len() >= 2
            && let Some(total) = parse_byte_amount(rhs_tokens[0], rhs_tokens[1]).filter(|&t| t > 0)
        {
            let lhs_tokens: Vec<&str> = lhs.split_whitespace().collect();
            let done = match lhs_tokens.as_slice() {
                [num, unit] => parse_byte_amount(num, unit),
                [num] => parse_byte_amount(num, rhs_tokens[1]),
                _ => None,
            };
            return Some(LiveFetchSample { repo, done, total });
        }
    }

    // Single total amount: `download <repo>: 24159191040 bytes` or `download <repo> 24.2 GB`.
    let tokens: Vec<&str> = after_repo.split_whitespace().collect();
    if tokens.len() >= 2
        && let Some(total) = parse_byte_amount(tokens[0], tokens[1]).filter(|&t| t > 0)
    {
        return Some(LiveFetchSample {
            repo,
            done: None,
            total,
        });
    }

    None
}

/// Validates `^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$` with traversal rejection.
pub fn is_valid_weight_repo(repo: &str) -> bool {
    split_valid_weight_repo(repo).is_some()
}

pub fn split_valid_weight_repo(repo: &str) -> Option<(&str, &str)> {
    if repo.contains('\\') || repo.contains('\0') {
        return None;
    }
    let (owner, name) = repo.split_once('/')?;
    if name.contains('/') {
        return None;
    }
    if !is_valid_repo_segment(owner) || !is_valid_repo_segment(name) {
        return None;
    }
    Some((owner, name))
}

fn is_valid_repo_segment(seg: &str) -> bool {
    if seg.is_empty() || seg == "." || seg == ".." || seg.contains("..") {
        return false;
    }
    let mut bytes = seg.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn dir_size_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir() {
                total = total.saturating_add(dir_size_bytes(&p));
            }
        }
    }
    total
}

/// Scans `<state>/recipes/hf/<owner>/<name>` and `<state>/loader/models/*` and returns
/// directory sizes keyed by `"owner/name"` (or model name for unmatched loader entries).
pub fn scan_weights_dir(paths: &Paths) -> BTreeMap<String, u64> {
    let mut weights = BTreeMap::new();
    let hf_root = paths.recipes_hf_dir();
    if let Ok(owners) = fs::read_dir(&hf_root) {
        for owner_entry in owners.flatten() {
            let owner_path = owner_entry.path();
            if !owner_path.is_dir() {
                continue;
            }
            let Some(owner) = owner_entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            let Ok(repos) = fs::read_dir(&owner_path) else {
                continue;
            };
            for repo_entry in repos.flatten() {
                let repo_path = repo_entry.path();
                if !repo_path.is_dir() {
                    continue;
                }
                let Some(repo) = repo_entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                let key = format!("{owner}/{repo}");
                if is_valid_weight_repo(&key) {
                    weights.insert(key, dir_size_bytes(&repo_path));
                }
            }
        }
    }

    let loader_models_root = paths.loader_dir().join("models");
    if let Ok(entries) = fs::read_dir(&loader_models_root) {
        let catalog_map = crate::loader::read_catalog_name_to_repo(&paths.loader_dir());
        for entry in entries.flatten() {
            let model_path = entry.path();
            if !model_path.is_dir() {
                continue;
            }
            let Some(dir_name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if dir_name.is_empty() || dir_name == "." || dir_name == ".." {
                continue;
            }
            let key = if let Some(repo) = catalog_map.get(&dir_name) {
                repo.clone()
            } else {
                let candidate = dir_name.replacen("--", "/", 1);
                if is_valid_weight_repo(&candidate) {
                    candidate
                } else {
                    dir_name
                }
            };
            let size = dir_size_bytes(&model_path);
            let slot = weights.entry(key).or_insert(0);
            *slot = slot.saturating_add(size);
        }
    }

    weights
}

/// Collects all unique `owner/name` repos referenced by any desired instance's recipe.
pub fn collect_desired_repos(desired_instances: &[DesiredInstance]) -> BTreeSet<String> {
    let mut repos = BTreeSet::new();
    for inst in desired_instances {
        if let Ok(validated) = validate_recipe(&inst.recipe_toml) {
            for r in validated.repos {
                repos.insert(r);
            }
        }
    }
    repos
}

/// Deletes valid weight cache directories listed in `remove_weights`, skipping repos that a
/// desired instance or a `protected` pinned download uses. Symlinked cache entries are never
/// followed. Returns true only when something was actually removed.
pub fn process_remove_weights(
    paths: &Paths,
    remove_weights: &[String],
    desired_instances: &[DesiredInstance],
    protected: &BTreeSet<String>,
) -> bool {
    if remove_weights.is_empty() {
        return false;
    }
    let in_use = collect_desired_repos(desired_instances);
    let mut removed_any = false;

    for repo in remove_weights {
        if split_valid_weight_repo(repo).is_none() {
            eprintln!("kindling: ignoring invalid remove_weights repo entry");
            continue;
        }
        if in_use.contains(repo) || protected.contains(repo) {
            continue;
        }

        match crate::downloads::purge_repo(paths, repo) {
            Ok(existed) => removed_any |= existed,
            Err(err) => eprintln!("kindling: failed to remove cached weights {repo}: {err}"),
        }

        let loader_name = loader_model_name(repo);
        if delete_loader_weights(paths, &loader_name) {
            removed_any = true;
        }
    }

    removed_any
}

fn delete_loader_weights(paths: &Paths, model_name: &str) -> bool {
    let mut removed = false;
    let loader_dir = paths.loader_dir();
    if crate::loader::delete_loader_request_sync(&loader_dir, model_name) {
        removed = true;
    }
    for req_name in crate::loader::find_loader_requests_for_model_sync(&loader_dir, model_name) {
        if req_name != model_name
            && crate::loader::delete_loader_request_sync(&loader_dir, &req_name)
        {
            removed = true;
        }
    }
    let stale_dir = paths.loader_dir().join("models").join(model_name);
    let real_dir = fs::symlink_metadata(&stale_dir).is_ok_and(|m| m.is_dir());
    if real_dir && fs::remove_dir_all(&stale_dir).is_ok() && !stale_dir.exists() {
        removed = true;
    }
    removed
}

/// Computes the low-memory watchdog threshold for `host_available_bytes()`.
/// - On CUDA/ROCm (or when no machine probe is provided): `headroom_bytes / 2`.
/// - On Apple Silicon Metal: macOS keeps reclaimable file cache in RAM and already
///   reserves `host_memory_bytes - device_memory_bytes` outside Metal's working set,
///   so use `effective_headroom_bytes / 2` with a `512 MiB` emergency floor (capped by
///   `headroom_bytes / 2` so `headroom_bytes == 0` still disables eviction).
pub fn watchdog_threshold_bytes(headroom_bytes: u64, probe: Option<&MachineProbe>) -> u64 {
    let raw_half = headroom_bytes / 2;
    match probe {
        Some(p) if p.inventory.backend == "metal" => {
            let eff_half = effective_headroom_bytes(headroom_bytes, p) / 2;
            eff_half
                .max(METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES)
                .min(raw_half)
        }
        _ => raw_half,
    }
}

/// Watchdog loop: reads host available memory every 2 s; when below the watchdog
/// threshold for 3 consecutive samples, stops the donation encoder first if running,
/// and only then considers evicting the most recently started active instance.
pub async fn run_watchdog(
    supervisor: Arc<Supervisor>,
    memory_reader: Arc<dyn MemoryReader>,
    probe: Option<MachineProbe>,
    donate: Option<Arc<DonateManager>>,
    shutdown: watch::Receiver<bool>,
) {
    run_watchdog_with_donate(
        supervisor,
        memory_reader,
        probe,
        donate,
        WATCHDOG_INTERVAL,
        shutdown,
    )
    .await;
}

pub async fn run_watchdog_with_interval(
    supervisor: Arc<Supervisor>,
    memory_reader: Arc<dyn MemoryReader>,
    probe: Option<MachineProbe>,
    interval: Duration,
    shutdown: watch::Receiver<bool>,
) {
    run_watchdog_with_donate(supervisor, memory_reader, probe, None, interval, shutdown).await;
}

pub async fn run_watchdog_with_donate(
    supervisor: Arc<Supervisor>,
    memory_reader: Arc<dyn MemoryReader>,
    probe: Option<MachineProbe>,
    donate: Option<Arc<DonateManager>>,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut low_streak: u32 = 0;

    loop {
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
        if *shutdown.borrow() {
            break;
        }

        let headroom = supervisor.settings().await.headroom_bytes;
        let threshold = watchdog_threshold_bytes(headroom, probe.as_ref());
        let avail = memory_reader.host_available_bytes();

        if avail < threshold {
            low_streak = low_streak.saturating_add(1);
            if low_streak >= WATCHDOG_SAMPLES {
                if let Some(ref donate_mgr) = donate
                    && donate_mgr.stop_for_low_memory().await
                {
                    eprintln!(
                        "kindling: watchdog stopped donation encoder for low_memory (avail={avail}, threshold={threshold}, headroom={headroom})"
                    );
                    low_streak = 0;
                    continue;
                }
                let evicted = supervisor
                    .stop_newest_for_low_memory(WATCHDOG_STOP_GRACE)
                    .await;
                if let Some(id) = evicted {
                    eprintln!(
                        "kindling: watchdog evicted {id} for low_memory (avail={avail}, threshold={threshold}, headroom={headroom})"
                    );
                    low_streak = 0;
                }
            }
        } else {
            low_streak = 0;
        }
    }
}

/// Parses the unified cgroup v2 path (`0::<path>`) from `/proc/self/cgroup` content.
pub fn parse_cgroup_v2_path(proc_self_cgroup: &str) -> Option<String> {
    for line in proc_self_cgroup.lines() {
        if let Some(rest) = line.strip_prefix("0::") {
            let trimmed = rest.trim().trim_start_matches('/');
            return Some(trimmed.to_string());
        }
    }
    None
}

/// Linux-only post-spawn OOM score adjustment and system-mode cgroup v2 memory cap.
/// Returns the created child cgroup directory (if any) so the supervisor can clean it up on exit.
#[cfg(target_os = "linux")]
pub fn apply_linux_isolation(
    instance_id: &str,
    pid: u32,
    budget_bytes: u64,
    oom_score_adj: i32,
    install_mode: InstallMode,
) -> Option<PathBuf> {
    use std::sync::atomic::{AtomicBool, Ordering};

    static CGROUP_WARNED: AtomicBool = AtomicBool::new(false);

    // 1. Prefer the managed process over system services if the kernel OOM killer triggers.
    let oom_path = format!("/proc/{pid}/oom_score_adj");
    if let Err(err) = fs::write(&oom_path, oom_score_adj.to_string()) {
        eprintln!("kindling: warning: failed to write {oom_path}: {err}");
    }

    // 2. Linux system mode only: cgroup v2 child memory.max = budget_bytes + 2 GiB.
    if install_mode != InstallMode::System {
        return None;
    }

    let proc_cgroup = match fs::read_to_string("/proc/self/cgroup") {
        Ok(s) => s,
        Err(err) => {
            if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "kindling: cgroup v2 isolation unavailable (/proc/self/cgroup: {err}); continuing with admission and watchdog"
                );
            }
            return None;
        }
    };

    let Some(rel_path) = parse_cgroup_v2_path(&proc_cgroup) else {
        if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "kindling: cgroup v2 hierarchy not detected; continuing with admission and watchdog"
            );
        }
        return None;
    };

    let own_dir = if rel_path.is_empty() {
        PathBuf::from("/sys/fs/cgroup")
    } else {
        PathBuf::from("/sys/fs/cgroup").join(rel_path)
    };
    let subtree_control = own_dir.join("cgroup.subtree_control");

    let current_controllers = fs::read_to_string(&subtree_control).unwrap_or_default();
    if !current_controllers
        .split_whitespace()
        .any(|c| c == "memory")
        && let Err(err) = fs::write(&subtree_control, "+memory")
    {
        if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "kindling: {} not writable ({err}); continuing with admission and watchdog",
                subtree_control.display()
            );
        }
        return None;
    }

    let child_dir = own_dir.join(format!("instances-{instance_id}"));
    if let Err(err) = fs::create_dir_all(&child_dir) {
        if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "kindling: failed to create cgroup {} ({err}); continuing with admission and watchdog",
                child_dir.display()
            );
        }
        return None;
    }

    let limit = budget_bytes.saturating_add(CGROUP_EXTRA_BYTES);
    if let Err(err) = fs::write(child_dir.join("memory.max"), limit.to_string()) {
        eprintln!(
            "kindling: failed to set memory.max on {}: {err}",
            child_dir.display()
        );
    }

    if let Err(err) = fs::write(child_dir.join("cgroup.procs"), pid.to_string()) {
        eprintln!(
            "kindling: failed to move pid {pid} into {}: {err}",
            child_dir.display()
        );
        let _ = fs::remove_dir(&child_dir);
        return None;
    }

    Some(child_dir)
}

#[cfg(not(target_os = "linux"))]
pub fn apply_linux_isolation(
    _instance_id: &str,
    _pid: u32,
    _budget_bytes: u64,
    _oom_score_adj: i32,
    _install_mode: InstallMode,
) -> Option<PathBuf> {
    None
}

pub fn cleanup_linux_cgroup(cgroup_dir: Option<&Path>) {
    if let Some(dir) = cgroup_dir {
        let _ = fs::remove_dir(dir);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::MachineInventory;

    fn rtx_3090_probe(free_gib: u64) -> MachineProbe {
        MachineProbe {
            inventory: MachineInventory {
                hostname: "rtx3090".to_string(),
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                device: "NVIDIA GeForce RTX 3090".to_string(),
                backend: "cuda".to_string(),
                device_arch: "sm_86".to_string(),
                driver: "550.54".to_string(),
                shares_host_memory: false,
                device_memory_bytes: 24 * GIB,
                host_memory_bytes: 64 * GIB,
            },
            device_free_bytes: Some(free_gib * GIB),
            host_available_bytes: 48 * GIB,
            supported: true,
        }
    }

    fn size_output(need_gib: u64, free_gib: u64) -> TesseraxSizeOutput {
        TesseraxSizeOutput {
            need: need_gib * GIB,
            fits: need_gib <= free_gib,
            headroom: 0,
            device: TesseraxSizeDevice {
                backend: "cuda".to_string(),
                total: 24 * GIB,
                free: Some(free_gib * GIB),
            },
            host: TesseraxSizeHost {
                total: 64 * GIB,
                available: 48 * GIB,
            },
        }
    }

    #[test]
    fn admission_allows_knob_raised_need_when_machine_capacity_and_live_free_fit() {
        let probe = rtx_3090_probe(22);
        let size = size_output(18, 22);
        let knobs = InstanceKnobs {
            max_model_len: Some(32768),
            slots: None,
            served_model_name: None,
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        };
        // budget=14 GiB < need=18 GiB, total=24 GiB, headroom=2 GiB, free=22 GiB -> 18+2=20 <= 22 & 24 -> fits!
        let res = evaluate_size_admission(&knobs, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe);
        assert_eq!(res, Ok(Some(18 * GIB)));

        // Also works when slots or kv_cache_tokens is overridden.
        let knobs_slots = InstanceKnobs {
            slots: Some(4),
            ..Default::default()
        };
        assert_eq!(
            evaluate_size_admission(&knobs_slots, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe),
            Ok(Some(18 * GIB))
        );
        let knobs_kv = InstanceKnobs {
            kv_cache_tokens: Some(65536),
            ..Default::default()
        };
        assert_eq!(
            evaluate_size_admission(&knobs_kv, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe),
            Ok(Some(18 * GIB))
        );
    }

    #[test]
    fn admission_rejects_knob_raised_need_with_no_fit_when_exceeding_capacity_or_free() {
        let probe = rtx_3090_probe(23);
        let knobs = InstanceKnobs {
            max_model_len: Some(65536),
            ..Default::default()
        };

        // Exceeds total capacity (23 + 2 = 25 > 24 GiB) -> NoFit with need_bytes.
        let size_too_big = size_output(23, 23);
        let err = evaluate_size_admission(
            &knobs,
            14 * GIB,
            0,
            2 * GIB,
            24 * GIB,
            &size_too_big,
            &probe,
        )
        .unwrap_err();
        assert_eq!(err.reason, InstanceReason::NoFit);
        assert_eq!(err.need_bytes, Some(23 * GIB));

        // Fits total capacity (18 + 2 <= 24) but exceeds live free (18 + 2 > 19 GiB) -> NoFit with need_bytes.
        let probe_low_free = rtx_3090_probe(19);
        let size_18 = size_output(18, 19);
        let err2 = evaluate_size_admission(
            &knobs,
            14 * GIB,
            0,
            2 * GIB,
            24 * GIB,
            &size_18,
            &probe_low_free,
        )
        .unwrap_err();
        assert_eq!(err2.reason, InstanceReason::NoFit);
        assert_eq!(err2.need_bytes, Some(18 * GIB));
    }

    #[test]
    fn admission_preserves_budget_exceeded_when_no_numeric_knob_overridden() {
        let probe = rtx_3090_probe(22);
        let size = size_output(18, 22);

        // No knobs at all -> BudgetExceeded.
        let err = evaluate_size_admission(
            &InstanceKnobs::default(),
            14 * GIB,
            0,
            2 * GIB,
            24 * GIB,
            &size,
            &probe,
        )
        .unwrap_err();
        assert_eq!(err.reason, InstanceReason::BudgetExceeded);
        assert_eq!(err.need_bytes, Some(18 * GIB));

        // Only served_model_name (non-numeric) -> still BudgetExceeded.
        let name_only = InstanceKnobs {
            served_model_name: Some("custom-name".to_string()),
            ..Default::default()
        };
        let err2 =
            evaluate_size_admission(&name_only, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe)
                .unwrap_err();
        assert_eq!(err2.reason, InstanceReason::BudgetExceeded);
        assert_eq!(err2.need_bytes, Some(18 * GIB));
    }

    #[test]
    fn knob_args_forward_default_reasoning_effort() {
        let knobs = InstanceKnobs {
            slots: Some(2),
            default_reasoning_effort: Some("high".to_string()),
            ..Default::default()
        };
        assert_eq!(
            knob_args(&knobs),
            ["--slots", "2", "--default-reasoning-effort", "high"]
        );
        assert!(knob_args(&InstanceKnobs::default()).is_empty());
    }
}

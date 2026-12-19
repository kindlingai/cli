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
const DISK_HEADROOM_BYTES: u64 = 5 * GIB;
const SIZE_PROBE_TIMEOUT: Duration = Duration::from_secs(300);
// The operator uses this budget and both argument builders.
pub const CGROUP_EXTRA_BYTES: u64 = 2 * GIB;
pub(crate) const INSTANCE_OOM_SCORE_ADJ: i32 = 800;
pub(crate) const DONATE_OOM_SCORE_ADJ: i32 = 900;
pub const METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES: u64 = 512 * (1u64 << 20);
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(2);
const WATCHDOG_SAMPLES: u32 = 3;
const WATCHDOG_STOP_GRACE: Duration = Duration::from_secs(10);
pub(crate) const WEIGHTS_SCAN_INTERVAL: Duration = Duration::from_secs(300);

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

pub(crate) struct StatvfsDiskReader;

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
pub(crate) struct AdmissionFailure {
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

/// Appends daemon-managed knob flags to `tesserax size`/`serve`.
pub fn append_knob_flags(cmd: &mut Command, knobs: &InstanceKnobs) {
    cmd.args(knob_args(knobs));
}

/// Adds `--recipe <dir>` and any `--profile`, both before the verb.
pub(crate) fn append_recipe_args(cmd: &mut Command, dir: &Path, profile: Option<&str>) {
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
const MIN_TESSERAX_MENTAT_VERSION: &str = "0.6.12";

/// `>= 0.6.12`, the first release with native `--mentat`.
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

/// First `tesserax` release accepting live recipes in `serve`/`size`.
pub const MIN_TESSERAX_LIVE_VERSION: &str = "0.8.0";

/// `>= 0.8.0`. `TESSERAX_VERSION` never outruns releases, so ask runtime.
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

/// `(mentat_spec, control_addr)` if `serve --mentat` replaces static `--rank`/`--peers`.
pub fn use_mentat_cluster<'a>(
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

/// `--mentat`: needs `cluster.mentat`, running Mentat, >= 0.6.12. Else static.
pub fn append_cluster_flags(
    cmd: &mut Command,
    cluster: &ClusterSpec,
    mentat_control_addr: Option<&str>,
    tesserax_version: &str,
) {
    if let Some((mentat, addr)) = use_mentat_cluster(cluster, mentat_control_addr, tesserax_version)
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

    // A hung engine must not hold the reconcile lock.
    cmd.kill_on_drop(true);
    let output = tokio::time::timeout(SIZE_PROBE_TIMEOUT, cmd.output())
        .await
        .context("tesserax size timed out")?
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

/// (a) active + new budget + headroom <= device memory.
fn budget_fits(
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

/// Headroom minus Metal's built-in OS reserve, avoiding double counting.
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

/// Free memory for check (c): docs/internals.md#live-free-memory
pub fn effective_free_bytes(probe: &MachineProbe) -> u64 {
    // Unified non-Metal: the lower of device and host free.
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

/// Most a new instance can need and still pass checks (a) and (c).
pub fn admission_room(probe: &MachineProbe, headroom_bytes: u64, active_budget_sum: u64) -> u64 {
    // (a): beside the active budgets on the whole device.
    let left = (probe.inventory.device_memory_bytes).saturating_sub(active_budget_sum);
    let free = match probe.inventory.backend == "metal" {
        // shortcut: Metal's (c) reads free memory from `size`, which `machine` clamps to
        // host, so the device stands in for it; use the probe once it is unclamped.
        true => left,
        false => effective_free_bytes(probe).min(left),
    };
    free.saturating_sub(effective_headroom_bytes(headroom_bytes, probe))
}

/// Admission check (c): `need + headroom_bytes <= effective_free_bytes(probe)`.
pub fn live_free_fits(need: u64, headroom_bytes: u64, probe: &MachineProbe) -> bool {
    need.saturating_add(headroom_bytes) <= effective_free_bytes(probe)
}

/// Metal-aware (c), as tessera's `frontend/command/src/size.rs`.
pub fn fits_live_free(
    need: u64,
    headroom_bytes: u64,
    active_budget_sum: u64,
    size_out: &TesseraxSizeOutput,
    probe: &MachineProbe,
) -> (bool, u64, u64) {
    let eff_headroom = effective_headroom_bytes(headroom_bytes, probe);
    let eff_free = if probe.inventory.backend == "metal" {
        // `machine` clamps free to host, omitting reclaimable cache.
        let metal_free = size_out
            .device
            .free
            .unwrap_or(probe.inventory.device_memory_bytes);
        // `size` free already excludes OS headroom. Subtract active budgets.
        metal_free.saturating_sub(active_budget_sum)
    } else {
        // CUDA/ROCm: strict `need + headroom <= free`.
        effective_free_bytes(probe)
    };
    let fits = need.saturating_add(eff_headroom) <= eff_free;
    (fits, eff_free, eff_headroom)
}

/// True when the user overrides any numeric sizing knob.
fn has_numeric_knob_override(knobs: &InstanceKnobs) -> bool {
    knobs.max_model_len.is_some() || knobs.slots.is_some() || knobs.kv_cache_tokens.is_some()
}

/// (b), (c). docs/internals.md#guard-admission-checks
#[allow(clippy::too_many_arguments)]
fn evaluate_size_admission(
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
        // Explicit numeric knobs may exceed budget if capacity fits.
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

    let (fits, eff_free, eff_headroom) = fits_live_free(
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

/// Returns true when an error indicates the target filesystem is out of space (`ENOSPC`).
pub(crate) fn is_no_space_error(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(io_err) = cause.downcast_ref::<std::io::Error>()
            && is_no_space_io(io_err)
        {
            return true;
        }
    }
    let msg = format!("{err:#}").to_ascii_lowercase();
    msg.contains("no space left on device")
        || msg.contains("enospc")
        || msg.contains("not enough space on the disk")
}

fn is_no_space_io(err: &std::io::Error) -> bool {
    if err.kind() == std::io::ErrorKind::StorageFull {
        return true;
    }
    #[cfg(unix)]
    if err.raw_os_error() == Some(28) {
        return true;
    }
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(39 | 112)) {
        return true;
    }
    false
}

/// Minimum free space across the daemon state root and weights cache directory (if separate).
fn min_target_disk_free(paths: &Paths, disk_reader: &dyn DiskReader) -> u64 {
    let root_free = disk_reader.disk_free_bytes(paths.root());
    let recipes_dir = paths.recipes_dir();
    if recipes_dir != paths.root().join("recipes") && recipes_dir.exists() {
        root_free.min(disk_reader.disk_free_bytes(&recipes_dir))
    } else {
        root_free
    }
}

/// Runs checks (a)-(c) before `fetch`. Both results carry need_bytes.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_admission(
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
        let reason = if is_no_space_error(&err) {
            InstanceReason::DiskFull
        } else {
            InstanceReason::NoFit
        };
        let detail = format!(
            "rule(b) tesserax size failed: backend={} budget={} err={err}",
            fresh_probe.inventory.backend, budget_bytes
        );
        AdmissionFailure {
            reason,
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

/// True if every repo is already cached and non-empty.
pub(crate) fn all_repos_cached(paths: &Paths, repos: &[String]) -> bool {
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

/// Needs `disk_bytes` + 5 GiB. `0` (gated): check live.
pub(crate) fn check_disk_space(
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
    let free = min_target_disk_free(paths, disk_reader);
    let required = disk_bytes.saturating_add(DISK_HEADROOM_BYTES);
    if free < required {
        return Err(format!(
            "disk free ({free} bytes) below required ({required} bytes = {disk_bytes} + 5 GiB)"
        ));
    }
    Ok(())
}

/// During `fetch`: `disk_free >= remaining_bytes + 5 GiB`.
pub(crate) fn check_live_disk_space(
    paths: &Paths,
    remaining_bytes: u64,
    disk_reader: &dyn DiskReader,
) -> std::result::Result<(), String> {
    let free = min_target_disk_free(paths, disk_reader);
    let required = remaining_bytes.saturating_add(DISK_HEADROOM_BYTES);
    if free < required {
        return Err(format!(
            "live disk free ({free} bytes) below required ({required} bytes = {remaining_bytes} remaining + 5 GiB)"
        ));
    }
    Ok(())
}

/// Strips ANSI CSI sequences from a progress line.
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

/// Line formats: docs/internals.md#guard-fetch-progress-lines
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

    // Skip nested `repo > file` steps: don't overwrite repo total.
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

    // Single total: `<repo>: N bytes` or `<repo> 24.2 GB`.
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

/// Cached weight sizes by `owner/name`, or loader model name.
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
        let catalog_map = crate::loader::read_catalog_repos(&paths.loader_dir());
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

/// All `owner/name` repos referenced by desired instances' recipes.
fn collect_desired_repos(desired_instances: &[DesiredInstance]) -> BTreeSet<String> {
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

/// Removes unused, unpinned cache dirs (never symlinks). True if removed.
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
    for req_name in crate::loader::find_loader_requests(&loader_dir, model_name) {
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

mod watchdog;
pub use watchdog::*;

#[cfg(test)]
mod guard_test;

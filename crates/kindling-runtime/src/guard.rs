use crate::donate::DonateManager;
use crate::loader::loader_model_name;
use crate::machine::{MachineProbe, P2pEnv, apply_tesserax_env, probe_machine};
use crate::paths::{InstallMode, Paths};
use crate::proto::{ClusterSpec, DesiredInstance, InstanceKnobs, MentatClusterSpec};
use crate::recipe::validate_recipe;
use crate::supervisor::Supervisor;
use anyhow::{Context, Result};
pub use kindling_core::guard::{
    DiskReader, GIB, MemoryReader, SysinfoMemoryReader, effective_free_bytes,
    effective_headroom_bytes,
};
pub(crate) use kindling_core::guard::{StatvfsDiskReader, knob_args, mentat_cluster_args};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::watch;

const DISK_HEADROOM_BYTES: u64 = 5 * GIB;
/// Short: it only feeds a warning before a start.
const SIZE_PROBE_TIMEOUT: Duration = Duration::from_secs(60);
pub(crate) const INSTANCE_OOM_SCORE_ADJ: i32 = 800;
pub(crate) const DONATE_OOM_SCORE_ADJ: i32 = 900;
pub const METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES: u64 = 512 * (1u64 << 20);
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(2);
const WATCHDOG_SAMPLES: u32 = 3;
const WATCHDOG_STOP_GRACE: Duration = Duration::from_secs(10);
pub(crate) const WEIGHTS_SCAN_INTERVAL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Default, Deserialize)]
pub struct TesseraxSizeDevice {
    #[serde(default)]
    pub backend: String,
    #[serde(default)]
    pub integrated: bool,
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
    pub available: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TesseraxSizeOutput {
    pub need: u64,
    #[serde(default)]
    pub ple: u64,
    #[serde(default)]
    pub host_need: u64,
    #[serde(default)]
    pub fits: bool,
    #[serde(default)]
    pub headroom: i64,
    #[serde(default)]
    pub device: TesseraxSizeDevice,
    #[serde(default)]
    pub host: TesseraxSizeHost,
}

impl TesseraxSizeOutput {
    /// Separate host RAM required by discrete-GPU PLE or host offload.
    pub fn host_required_bytes(&self) -> u64 {
        self.host_need.max(self.ple)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveFetchSample {
    pub repo: Option<String>,
    pub done: Option<u64>,
    pub total: u64,
}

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

pub async fn probe_size(
    tesserax_bin: &Path,
    paths: &Paths,
    recipe_dir: &Path,
    profile: Option<&str>,
    knobs: &InstanceKnobs,
    memory_limit_bytes: Option<u64>,
    p2p: P2pEnv,
) -> Result<TesseraxSizeOutput> {
    let mut cmd = Command::new(tesserax_bin);
    append_recipe_args(&mut cmd, recipe_dir, profile);
    cmd.arg("size");
    append_knob_flags(&mut cmd, knobs);
    apply_tesserax_env(&mut cmd, paths, memory_limit_bytes, None, p2p);
    cmd.env("TESSERA_RECIPES", paths.client_recipes_dir());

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

/// Room under `--budget-gb`: min(live free, budget). Otherwise `None`.
pub fn v2_room(probe: &MachineProbe, budget_gb: Option<u64>) -> Option<u64> {
    let cap = budget_gb?.saturating_mul(GIB);
    let installed = probe.inventory.device_memory_bytes;
    let room = if probe.inventory.backend == "metal" {
        if installed > 0 {
            cap.min(installed)
        } else {
            cap
        }
    } else {
        let live = if installed > 0 {
            effective_free_bytes(probe).min(installed)
        } else {
            effective_free_bytes(probe)
        };
        cap.min(live)
    };
    (installed == 0 || room < installed).then_some(room)
}

/// Models that a new one shares the machine with.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ActiveModels {
    pub declared_bytes: u64,
    /// One is fetching or loading: free memory misses its need.
    pub starting: bool,
}

fn free_beside(active: ActiveModels, probe: &MachineProbe) -> u64 {
    let left = (probe.inventory.device_memory_bytes).saturating_sub(active.declared_bytes);
    if probe.inventory.backend == "metal" {
        // shortcut: declared needs, until `machine` stops clamping Metal memory.
        return left;
    }
    let free = effective_free_bytes(probe);
    if active.starting {
        free.min(left)
    } else {
        free
    }
}

/// Detects errors indicating a full target filesystem (`ENOSPC`).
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

/// Minimum free space across daemon state and separate weights cache.
fn min_disk_free(paths: &Paths, disk_reader: &dyn DiskReader) -> u64 {
    let root_free = disk_reader.disk_free_bytes(paths.root());
    let recipes_dir = paths.recipes_dir();
    if recipes_dir != paths.root().join("recipes") && recipes_dir.exists() {
        root_free.min(disk_reader.disk_free_bytes(&recipes_dir))
    } else {
        root_free
    }
}

/// Refuses before `fetch`, with both numbers. docs/internals.md#guard-admission-check
pub(crate) async fn check_admission(
    tesserax_bin: &Path,
    paths: &Paths,
    need_bytes: Option<u64>,
    active: Option<ActiveModels>,
) -> std::result::Result<(), String> {
    let (Some(need), Some(active)) = (need_bytes, active) else {
        return Ok(());
    };
    let probe = probe_machine(tesserax_bin, paths)
        .await
        .map_err(|err| format!("cannot read free memory beside the running models: {err:#}"))?;
    let free = free_beside(active, &probe);
    if need <= free {
        return Ok(());
    }
    let gib = |bytes: u64| bytes as f64 / GIB as f64;
    Err(format!(
        "needs {:.2} GiB but only {:.2} GiB is free beside the models already running",
        gib(need),
        gib(free)
    ))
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
    let free = min_disk_free(paths, disk_reader);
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
    let free = min_disk_free(paths, disk_reader);
    let required = remaining_bytes.saturating_add(DISK_HEADROOM_BYTES);
    if free < required {
        return Err(format!(
            "live disk free ({free} bytes) below required ({required} bytes = {remaining_bytes} remaining + 5 GiB)"
        ));
    }
    Ok(())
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
        if let Ok(validated) = validate_recipe(crate::local_state::pinned_recipe(inst)) {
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

mod progress;
mod watchdog;
pub use progress::*;
pub use watchdog::*;

#[cfg(test)]
mod guard_test;

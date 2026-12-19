use crate::paths::Paths;
use crate::proto::MachineInventory;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use sysinfo::{MemoryRefreshKind, RefreshKind, System};
use tokio::process::Command;

const MACHINE_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

const GIB: f64 = (1u64 << 30) as f64;

#[derive(Debug, Clone, Deserialize)]
struct TesseraxMachineOutput {
    pub os: String,
    pub arch: String,
    pub device: String,
    pub backend: String,
    #[serde(default)]
    pub device_arch: String,
    #[serde(default)]
    pub driver: String,
    #[serde(default)]
    pub shares_host_memory: bool,
    pub device_memory_gb: f64,
    pub device_free_gb: Option<f64>,
    pub host_memory_gb: f64,
    pub host_available_gb: f64,
    #[serde(default)]
    pub class: String,
    #[serde(default)]
    pub ram_step: u64,
}

#[derive(Debug, Clone)]
pub struct MachineProbe {
    pub inventory: MachineInventory,
    pub device_free_bytes: Option<u64>,
    pub host_available_bytes: u64,
    pub supported: bool,
    /// The engine's machine class and RAM step in GiB.
    pub class: String,
    pub ram_step: u64,
}

pub fn gb_to_bytes(gb: f64) -> u64 {
    if !gb.is_finite() || gb <= 0.0 {
        return 0;
    }
    (gb * GIB).round() as u64
}

/// Backends supported for local model serving (includes CPU `"host"`).
pub fn is_supported_backend(backend: &str) -> bool {
    matches!(backend, "cuda" | "rocm" | "metal" | "intel" | "host")
}

/// GPU backends supported for Campfire encoding and idle donation.
pub fn is_supported_gpu_backend(backend: &str) -> bool {
    matches!(backend, "cuda" | "rocm" | "metal" | "intel")
}

/// Detects `metal`, `cuda`, `rocm`, `intel` or `host` without tesserax.
pub fn detect_backend_native() -> &'static str {
    detect_backend_from_fs(
        std::env::consts::OS,
        std::env::consts::ARCH,
        Path::new("/dev"),
        Path::new("/sys/class/drm"),
        &nvidia_smi_path(),
    )
}

fn nvidia_smi_path() -> PathBuf {
    if cfg!(windows) {
        let root = std::env::var_os("SystemRoot").unwrap_or_else(|| r"C:\Windows".into());
        PathBuf::from(root).join("System32").join("nvidia-smi.exe")
    } else {
        PathBuf::from("/usr/bin/nvidia-smi")
    }
}

pub fn detect_backend_from_fs(
    os: &str,
    arch: &str,
    dev_dir: &Path,
    sys_drm_dir: &Path,
    nvidia_smi: &Path,
) -> &'static str {
    if os == "macos" && arch == "aarch64" {
        return "metal";
    }
    if os == "windows" {
        return if nvidia_smi.is_file() { "cuda" } else { "host" };
    }
    if os != "linux" {
        return "host";
    }

    // NVIDIA: `/dev/nvidia*` or `nvidia-smi`.
    if has_nvidia_device(dev_dir) || nvidia_smi.is_file() {
        return "cuda";
    }
    // AMD: `/dev/kfd`.
    if dev_dir.join("kfd").exists() {
        return "rocm";
    }
    // Intel: a `renderD*` node with PCI vendor `0x8086`.
    if has_intel_node(dev_dir, sys_drm_dir) {
        return "intel";
    }

    "host"
}

fn has_nvidia_device(dev_dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dev_dir) else {
        return false;
    };
    entries.flatten().any(|entry| {
        entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("nvidia"))
    })
}

fn has_intel_node(dev_dir: &Path, sys_drm_dir: &Path) -> bool {
    let dri_dir = dev_dir.join("dri");
    let Ok(entries) = std::fs::read_dir(&dri_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if !name.starts_with("renderD") {
            continue;
        }
        let vendor_path = sys_drm_dir.join(&name).join("device").join("vendor");
        if let Ok(vendor) = std::fs::read_to_string(&vendor_path)
            && vendor.trim().eq_ignore_ascii_case("0x8086")
        {
            return true;
        }
    }
    false
}

pub fn parse_machine_json(json_str: &str, hostname: String) -> Result<MachineProbe> {
    let line = json_str
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .context("tesserax machine produced empty stdout")?;
    let parsed: TesseraxMachineOutput =
        serde_json::from_str(line).context("failed to parse tesserax machine JSON")?;

    let supported = is_supported_backend(&parsed.backend);
    let is_host = parsed.backend == "host";
    let shares_host_memory = parsed.shares_host_memory || is_host;
    let host_memory_bytes = gb_to_bytes(parsed.host_memory_gb);
    let raw_device_memory_bytes = gb_to_bytes(parsed.device_memory_gb);
    let device_memory_bytes = if is_host && raw_device_memory_bytes == 0 {
        host_memory_bytes
    } else {
        raw_device_memory_bytes
    };
    let host_available_bytes = gb_to_bytes(parsed.host_available_gb);
    let device_free_bytes = match parsed.device_free_gb.map(gb_to_bytes) {
        Some(df) if is_host => Some(df.min(host_available_bytes)),
        Some(df) => Some(df),
        None if is_host => Some(host_available_bytes),
        None => None,
    };
    let inventory = MachineInventory {
        hostname,
        os: parsed.os,
        arch: parsed.arch,
        device: parsed.device,
        backend: parsed.backend,
        device_arch: parsed.device_arch,
        driver: parsed.driver,
        shares_host_memory,
        device_memory_bytes,
        host_memory_bytes,
    };

    Ok(MachineProbe {
        inventory,
        device_free_bytes,
        host_available_bytes,
        supported,
        class: parsed.class,
        ram_step: parsed.ram_step,
    })
}

pub fn get_hostname() -> String {
    System::host_name()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "unknown".to_string())
}

const GPU_ENV_PASS_THROUGH: &[&str] = &[
    "CUDA_HOME",
    "CUDA_PATH",
    "CUDA_VISIBLE_DEVICES",
    "NVIDIA_VISIBLE_DEVICES",
    "NVIDIA_DRIVER_CAPABILITIES",
    "ROCM_PATH",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
    "HSA_OVERRIDE_GFX_VERSION",
    "LD_LIBRARY_PATH",
    "ZE_AFFINITY_MASK",
    "ZE_ENABLE_PCI_ID_DEVICE_ORDER",
    "ZES_ENABLE_SYSMAN",
    "ONEAPI_DEVICE_SELECTOR",
    "OCL_ICD_FILENAMES",
    "SYCL_CACHE_PERSISTENT",
];

/// Windows start needs: loader, temp, shell lookups. Rest dropped.
#[cfg(windows)]
pub(crate) const WINDOWS_ENV_PASS_THROUGH: &[&str] = &[
    "SystemRoot",
    "SystemDrive",
    "windir",
    "TEMP",
    "TMP",
    "ComSpec",
    "PATHEXT",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
    "COMPUTERNAME",
    "ProgramData",
];

/// Only `HOME`, system `PATH`. Windows adds pass-throughs, `USERPROFILE`.
pub fn apply_base_env(cmd: &mut std::process::Command, home: &Path) {
    cmd.env_clear();
    cmd.env("HOME", home);
    #[cfg(unix)]
    cmd.env("PATH", "/usr/bin:/bin");
    #[cfg(windows)]
    {
        for var in WINDOWS_ENV_PASS_THROUGH {
            if let Some(val) = std::env::var_os(var) {
                cmd.env(var, val);
            }
        }
        let root = std::env::var_os("SystemRoot").unwrap_or_else(|| r"C:\Windows".into());
        let root = root.to_string_lossy();
        cmd.env("PATH", format!(r"{root}\System32;{root}"));
        cmd.env("USERPROFILE", home);
    }
}

pub fn apply_gpu_env_passthrough(cmd: &mut Command) {
    for var in GPU_ENV_PASS_THROUGH {
        if let Ok(val) = std::env::var(var)
            && !val.is_empty()
        {
            cmd.env(var, val);
        }
    }
}

/// P2P policy passed to `tesserax` children via env vars.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct P2pEnv {
    /// Default `true`. `false` sets `TESSERA_NO_P2P=1`.
    pub p2p: bool,
    /// Default `false`. `true` sets `TESSERA_P2P_SEED=1`.
    pub p2p_seed: bool,
}

impl Default for P2pEnv {
    fn default() -> Self {
        Self {
            p2p: true,
            p2p_seed: false,
        }
    }
}

impl P2pEnv {
    /// Layers explicit CLI flags (`--no-p2p`, `--p2p-seed`) over optional persisted settings.
    pub fn resolve(
        no_p2p_flag: bool,
        p2p_seed_flag: bool,
        settings_p2p: Option<bool>,
        settings_p2p_seed: Option<bool>,
    ) -> Self {
        let p2p = if no_p2p_flag {
            false
        } else {
            settings_p2p.unwrap_or(true)
        };
        let p2p_seed = if p2p_seed_flag {
            true
        } else if no_p2p_flag {
            false
        } else {
            settings_p2p_seed.unwrap_or(false)
        };
        Self { p2p, p2p_seed }
    }

    /// Reads peer-to-peer policy from `DesiredSettings`.
    pub fn from_desired_settings(settings: &crate::proto::DesiredSettings) -> Self {
        Self {
            p2p: settings.p2p_enabled(),
            p2p_seed: settings.p2p_seed_enabled(),
        }
    }

    /// Persisted P2P policy (`desired.json`/`local.toml`), overlaid by CLI flags.
    pub fn from_paths(paths: &Paths, no_p2p_flag: bool, p2p_seed_flag: bool) -> Self {
        let (settings_p2p, settings_p2p_seed) = if crate::local_state::is_linked(paths) {
            crate::local_state::load_persisted_desired(paths)
                .map(|p| (p.desired.settings.p2p, p.desired.settings.p2p_seed))
                .unwrap_or((None, None))
        } else {
            crate::local_state::load_local_config(paths)
                .ok()
                .flatten()
                .map(|c| (c.settings.p2p, c.settings.p2p_seed))
                .unwrap_or((None, None))
        };
        Self::resolve(no_p2p_flag, p2p_seed_flag, settings_p2p, settings_p2p_seed)
    }
}

pub fn apply_tesserax_env(
    cmd: &mut Command,
    paths: &Paths,
    budget_bytes: Option<u64>,
    loader_store: Option<&Path>,
    p2p: P2pEnv,
) {
    apply_base_env(cmd.as_std_mut(), paths.root());
    cmd.env("HF_HOME", paths.hf_dir());
    cmd.env("TESSERA_RECIPES", paths.recipes_dir());
    if let Some(bytes) = budget_bytes {
        cmd.env("TESSERA_MEMORY", bytes.to_string());
    }
    if let Some(store) = loader_store {
        cmd.env("MODEL_LOADER_STORE", store);
    }
    if !p2p.p2p {
        cmd.env("TESSERA_NO_P2P", "1");
    }
    if p2p.p2p_seed {
        cmd.env("TESSERA_P2P_SEED", "1");
    }
    if let Some(hf_token) = crate::paths::read_trimmed_secret(&paths.hf_token_file()) {
        cmd.env("HF_TOKEN", hf_token);
    }
    apply_gpu_env_passthrough(cmd);
    #[cfg(debug_assertions)]
    for var in [
        "FAKE_MACHINE",
        "FAKE_NEED",
        "FAKE_RSS_MB",
        "FAKE_DEVICE_FREE_GB",
        "FAKE_HOST_AVAILABLE_GB",
        "FAKE_FETCH_STDERR",
        "FAKE_FETCH_DELAY_MS",
        "FAKE_SIZE_DEVICE_FREE",
        "FAKE_SIZE_BACKEND",
        "FAKE_JOIN_MS",
        "FAKE_REALTIME",
        "FAKE_DUMP_ENV",
        "FAKE_TUNE_MODE",
        "FAKE_TUNE_DELAY_MS",
        "FAKE_TUNE_VERDICT",
        "FAKE_TUNE_LOG",
        "FAKE_RECIPE_FITS",
        "FAKE_RECIPE_FAIL",
        "FAKE_RECIPE_DELAY_MS",
    ] {
        if let Ok(val) = std::env::var(var) {
            cmd.env(var, val);
        }
    }
}

/// Runs `tesserax --cli-json` and returns its stdout.
async fn run_cli_json(bin: &Path, home: &Path) -> Result<Vec<u8>> {
    use std::process::Stdio;
    use std::time::Duration;

    let mut probe = Command::new(bin);
    apply_base_env(probe.as_std_mut(), home);
    probe
        .arg("--cli-json")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(10), probe.output())
        .await
        .context("--cli-json timed out")??;
    anyhow::ensure!(
        output.status.success(),
        "--cli-json exited with {}",
        output.status
    );
    Ok(output.stdout)
}

/// `--cli-json`. Old/failing engines get [`EngineSurface::without_engine`](crate::surface::EngineSurface::without_engine).
async fn read_engine_surface(bin: &Path, paths: &Paths) -> crate::surface::EngineSurface {
    use crate::surface::EngineSurface;

    match run_cli_json(bin, paths.root()).await {
        Ok(stdout) => EngineSurface::from_cli_json(&stdout).unwrap_or_else(|| {
            eprintln!(
                "kindling: {} --cli-json has no routes or recipe keys (schema < {}); update tesserax",
                bin.display(),
                crate::surface::MIN_SURFACE_SCHEMA,
            );
            EngineSurface::without_engine().clone()
        }),
        Err(err) => {
            eprintln!("kindling: {} --cli-json failed ({err:#})", bin.display());
            EngineSurface::without_engine().clone()
        }
    }
}

/// Call before validating/routing: adopts `bin` if it changed.
pub async fn use_engine(bin: &Path, paths: &Paths) {
    type Stamp = (PathBuf, Option<std::time::SystemTime>, u64);
    static ASKED: std::sync::Mutex<Option<Stamp>> = std::sync::Mutex::new(None);

    let Ok(meta) = std::fs::metadata(bin) else {
        return;
    };
    let stamp = (bin.to_path_buf(), meta.modified().ok(), meta.len());
    if ASKED.lock().unwrap_or_else(|e| e.into_inner()).as_ref() == Some(&stamp) {
        return;
    }
    crate::surface::EngineSurface::set_current(read_engine_surface(bin, paths).await);
    *ASKED.lock().unwrap_or_else(|e| e.into_inner()) = Some(stamp);
}

/// The installed engine's route table: see [`read_engine_surface`].
#[cfg(all(unix, test))]
async fn read_workload_routes(bin: &Path, paths: &Paths) -> crate::surface::WorkloadRoutes {
    read_engine_surface(bin, paths).await.routes
}

#[cfg(any(windows, test))]
pub async fn require_loader_owner(bin: &Path, home: &Path) -> Result<PathBuf> {
    #[derive(Deserialize)]
    struct Surface {
        env: Vec<String>,
    }

    // Resolve the junction once: probe and launch same build.
    let bin = bin
        .canonicalize()
        .context("cannot resolve tesserax; pass its full path")?;
    let stdout = run_cli_json(&bin, home).await?;
    let surface: Surface = serde_json::from_slice(&stdout).context("invalid --cli-json output")?;
    anyhow::ensure!(
        surface
            .env
            .iter()
            .any(|name| name == "MODEL_LOADER_LOCAL_OWNER"),
        "--cli-json does not advertise MODEL_LOADER_LOCAL_OWNER"
    );
    Ok(bin)
}

pub async fn probe_machine(tesserax_bin: &Path, paths: &Paths) -> Result<MachineProbe> {
    let mut cmd = Command::new(tesserax_bin);
    cmd.arg("machine").kill_on_drop(true);
    apply_tesserax_env(&mut cmd, paths, None, None, P2pEnv::default());

    let output = tokio::time::timeout(MACHINE_PROBE_TIMEOUT, cmd.output())
        .await
        .context("tesserax machine timed out")?
        .with_context(|| format!("failed to run {} machine", tesserax_bin.display()))?;
    if !output.status.success() {
        anyhow::bail!("tesserax machine exited with status {}", output.status);
    }

    let stdout =
        String::from_utf8(output.stdout).context("tesserax machine output was not valid UTF-8")?;
    parse_machine_json(&stdout, get_hostname())
}

/// The engine's pick for a v2 model, from `recipe --json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct V2Pick {
    pub name: String,
    pub class: String,
    pub ram_step: u64,
    pub chosen: Option<V2Chosen>,
    pub notes: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct V2Chosen {
    pub variant: String,
    pub role: Option<String>,
    pub kv_dtype: Option<String>,
    pub slots: Option<u64>,
    pub kv_cache_tokens: Option<u64>,
    pub max_model_len: Option<u64>,
    pub need_bytes: Option<u64>,
    /// The flat resolved recipe for this pick.
    pub recipe: Option<serde_json::Value>,
    pub layers: Vec<V2Layer>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct V2Layer {
    pub doc: String,
    pub path: String,
    pub source: String,
}

impl V2Pick {
    /// The chosen variant, or why nothing fits.
    pub fn choice(&self, model: &str) -> Result<&V2Chosen> {
        self.chosen.as_ref().with_context(|| {
            format!(
                "`{model}`: could not select a variant on {}: {}",
                self.class,
                notes_text(&self.notes)
            )
        })
    }
}

/// The engine's notes as plain words.
pub fn notes_text(notes: &[serde_json::Value]) -> String {
    let word = |v: &serde_json::Value| v.as_str().map_or_else(|| v.to_string(), str::to_string);
    let line = |n: &serde_json::Value| {
        let Some(map) = n.as_object() else {
            return word(n);
        };
        let kind = map.get("kind").map(word).unwrap_or_default();
        let rest: Vec<String> = map
            .iter()
            .filter(|(k, _)| *k != "kind")
            .map(|(k, v)| format!("{k} {}", word(v)))
            .collect();
        let kind = kind.replace('_', " ");
        match rest.is_empty() {
            true => kind,
            false => format!("{kind} ({})", rest.join(", ")),
        }
    };
    match notes.iter().map(line).collect::<Vec<_>>().join("; ") {
        s if s.is_empty() => "the engine did not say why".to_string(),
        s => s,
    }
}

/// Asks the engine which v2 variant fits here.
pub async fn resolve_v2(
    tesserax_bin: &Path,
    paths: &Paths,
    recipe: &str,
    variant: Option<&str>,
    slots: Option<u64>,
    room_bytes: Option<u64>,
) -> Result<V2Pick> {
    let mut cmd = Command::new(tesserax_bin);
    cmd.arg("--recipe").arg(recipe);
    if let Some(v) = variant {
        cmd.arg("--variant").arg(v);
    }
    if let Some(n) = slots {
        cmd.arg("--slots").arg(n.to_string());
    }
    cmd.arg("recipe").arg("--json");
    // Sets device memory too, so only shared-memory callers keep their class.
    if let Some(bytes) = room_bytes {
        cmd.arg("--vram-gib").arg((bytes as f64 / GIB).to_string());
    }
    cmd.stdin(std::process::Stdio::null()).kill_on_drop(true);
    apply_tesserax_env(&mut cmd, paths, None, None, P2pEnv::default());
    // A client that cannot write the daemon's recipe cache resolves into its own.
    cmd.env("TESSERA_RECIPES", paths.client_recipes_dir());
    let output = cmd
        .output()
        .await
        .with_context(|| format!("failed to run {} recipe", tesserax_bin.display()))?;
    if !output.status.success() {
        anyhow::bail!(
            "tesserax could not resolve {recipe}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    serde_json::from_slice(&output.stdout).context("failed to parse tesserax recipe JSON")
}

/// The engine's flat resolved v2 recipe as TOML; nulls are dropped, as the engine does.
pub fn v2_recipe_toml(recipe: &serde_json::Value) -> Result<String> {
    use serde_json::Value;
    fn drop_nulls(v: &Value) -> Option<Value> {
        match v {
            Value::Null => None,
            Value::Array(items) => {
                Some(Value::Array(items.iter().filter_map(drop_nulls).collect()))
            }
            Value::Object(map) => Some(Value::Object(
                map.iter()
                    .filter_map(|(k, v)| Some((k.clone(), drop_nulls(v)?)))
                    .collect(),
            )),
            other => Some(other.clone()),
        }
    }
    let table = drop_nulls(recipe)
        .filter(Value::is_object)
        .context("the engine's resolved recipe is empty")?;
    toml::to_string(&table).context("the engine's resolved recipe is not valid TOML")
}

#[cfg(unix)]
pub fn disk_space_bytes(path: &Path) -> Option<(u64, u64)> {
    let stat = nix::sys::statvfs::statvfs(path).ok()?;
    let frsize = stat.fragment_size() as u128;
    let bavail = stat.blocks_available() as u128;
    let btotal = stat.blocks() as u128;
    let free = (frsize * bavail).min(u64::MAX as u128) as u64;
    let total = (frsize * btotal).min(u64::MAX as u128) as u64;
    Some((free, total))
}

#[cfg(unix)]
pub fn disk_free_bytes(path: &Path) -> u64 {
    disk_space_bytes(path).map_or(0, |(free, _)| free)
}

#[cfg(windows)]
pub fn disk_space_bytes(path: &Path) -> Option<(u64, u64)> {
    let abs = std::path::absolute(path).ok()?;
    let disks = sysinfo::Disks::new_with_refreshed_list();
    longest_mount(
        &abs,
        disks
            .list()
            .iter()
            .map(|d| (d.mount_point(), (d.available_space(), d.total_space()))),
    )
}

#[cfg(windows)]
pub fn disk_free_bytes(path: &Path) -> u64 {
    disk_space_bytes(path).map_or(0, |(free, _)| free)
}

/// Value of the longest mount point prefixing `path`.
#[cfg(any(windows, test))]
fn longest_mount<'a, T>(path: &Path, mounts: impl Iterator<Item = (&'a Path, T)>) -> Option<T> {
    mounts
        .filter(|(mount, _)| path.starts_with(mount))
        .max_by_key(|(mount, _)| mount.components().count())
        .map(|(_, v)| v)
}

pub fn host_available_bytes() -> u64 {
    let sys = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    sys.available_memory()
}

pub fn fallback_native_probe() -> MachineProbe {
    let backend = detect_backend_native().to_string();
    let sys = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    let host_total = sys.total_memory();
    let host_avail = host_available_bytes();
    let shares_host_memory = matches!(backend.as_str(), "metal" | "host");
    MachineProbe {
        inventory: MachineInventory {
            hostname: get_hostname(),
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            device: format!("{} (tesserax not installed)", backend),
            backend: backend.clone(),
            device_arch: String::new(),
            driver: String::new(),
            shares_host_memory,
            device_memory_bytes: if shares_host_memory { host_total } else { 0 },
            host_memory_bytes: host_total,
        },
        device_free_bytes: None,
        host_available_bytes: host_avail,
        supported: false,
        class: String::new(),
        ram_step: 0,
    }
}

#[cfg(test)]
mod machine_test;

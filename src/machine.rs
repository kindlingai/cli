use crate::paths::Paths;
use crate::proto::MachineInventory;
use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::Path;
use sysinfo::{MemoryRefreshKind, RefreshKind, System};
use tokio::process::Command;

const GIB: f64 = (1u64 << 30) as f64;

#[derive(Debug, Clone, Deserialize)]
pub struct TesseraxMachineOutput {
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
}

#[derive(Debug, Clone)]
pub struct MachineProbe {
    pub inventory: MachineInventory,
    pub device_free_bytes: Option<u64>,
    pub host_available_bytes: u64,
    pub supported: bool,
}

pub fn gb_to_bytes(gb: f64) -> u64 {
    if !gb.is_finite() || gb <= 0.0 {
        return 0;
    }
    (gb * GIB).round() as u64
}

pub fn is_supported_backend(backend: &str) -> bool {
    matches!(backend, "cuda" | "rocm" | "metal" | "intel")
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
    let inventory = MachineInventory {
        hostname,
        os: parsed.os,
        arch: parsed.arch,
        device: parsed.device,
        backend: parsed.backend,
        device_arch: parsed.device_arch,
        driver: parsed.driver,
        shares_host_memory: parsed.shares_host_memory,
        device_memory_bytes: gb_to_bytes(parsed.device_memory_gb),
        host_memory_bytes: gb_to_bytes(parsed.host_memory_gb),
    };

    Ok(MachineProbe {
        inventory,
        device_free_bytes: parsed.device_free_gb.map(gb_to_bytes),
        host_available_bytes: gb_to_bytes(parsed.host_available_gb),
        supported,
    })
}

pub fn get_hostname() -> String {
    nix::unistd::gethostname()
        .ok()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "unknown".to_string())
}

pub const GPU_ENV_PASS_THROUGH: &[&str] = &[
    "CUDA_HOME",
    "CUDA_PATH",
    "ROCM_PATH",
    "LD_LIBRARY_PATH",
    "ZE_AFFINITY_MASK",
    "ZE_ENABLE_PCI_ID_DEVICE_ORDER",
    "ZES_ENABLE_SYSMAN",
    "ONEAPI_DEVICE_SELECTOR",
    "OCL_ICD_FILENAMES",
    "SYCL_CACHE_PERSISTENT",
];

pub fn apply_gpu_env_passthrough(cmd: &mut Command) {
    for var in GPU_ENV_PASS_THROUGH {
        if let Ok(val) = std::env::var(var)
            && !val.is_empty()
        {
            cmd.env(var, val);
        }
    }
}

pub fn apply_tesserax_env(
    cmd: &mut Command,
    paths: &Paths,
    budget_bytes: Option<u64>,
    loader_store: Option<&Path>,
) {
    cmd.env_clear();
    cmd.env("PATH", "/usr/bin:/bin");
    cmd.env("HOME", paths.root());
    cmd.env("HF_HOME", paths.hf_dir());
    cmd.env("TESSERA_RECIPES", paths.recipes_dir());
    if let Some(bytes) = budget_bytes {
        cmd.env("TESSERA_MEMORY", bytes.to_string());
    }
    if let Some(store) = loader_store {
        cmd.env("MODEL_LOADER_STORE", store);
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
    ] {
        if let Ok(val) = std::env::var(var) {
            cmd.env(var, val);
        }
    }
}

pub async fn probe_machine(tesserax_bin: &Path, paths: &Paths) -> Result<MachineProbe> {
    let mut cmd = Command::new(tesserax_bin);
    cmd.arg("machine");
    apply_tesserax_env(&mut cmd, paths, None, None);

    let output = cmd
        .output()
        .await
        .with_context(|| format!("failed to run {} machine", tesserax_bin.display()))?;
    if !output.status.success() {
        anyhow::bail!("tesserax machine exited with status {}", output.status);
    }

    let stdout =
        String::from_utf8(output.stdout).context("tesserax machine output was not valid UTF-8")?;
    parse_machine_json(&stdout, get_hostname())
}

pub fn disk_free_bytes(path: &Path) -> u64 {
    let Ok(stat) = nix::sys::statvfs::statvfs(path) else {
        return 0;
    };
    let frsize = stat.fragment_size() as u128;
    let bavail = stat.blocks_available() as u128;
    (frsize * bavail).min(u64::MAX as u128) as u64
}

pub fn host_available_bytes() -> u64 {
    let sys = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    sys.available_memory()
}

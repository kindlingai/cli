use crate::paths::Paths;
use crate::proto::MachineInventory;
use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::{Path, PathBuf};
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

/// Backends supported for local model serving (includes CPU `"host"`).
pub fn is_supported_backend(backend: &str) -> bool {
    matches!(backend, "cuda" | "rocm" | "metal" | "intel" | "host")
}

/// GPU backends supported for Campfire encoding and idle donation.
pub fn is_supported_gpu_backend(backend: &str) -> bool {
    matches!(backend, "cuda" | "rocm" | "metal" | "intel")
}

/// Lightweight native backend auto-detection that works before `tesserax` is installed.
///
/// - macOS arm64 -> `"metal"`
/// - Linux:
///   - `/dev/nvidia*` or `/usr/bin/nvidia-smi` -> `"cuda"`
///   - `/dev/kfd` -> `"rocm"`
///   - `/dev/dri/renderD*` with Intel PCI vendor `0x8086` -> `"intel"`
///   - fallback -> `"host"`
/// - Other OS/arch -> `"host"`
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

    if has_nvidia_device(dev_dir) || nvidia_smi.is_file() {
        return "cuda";
    }
    if dev_dir.join("kfd").exists() {
        return "rocm";
    }
    if has_intel_drm_render_node(dev_dir, sys_drm_dir) {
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

fn has_intel_drm_render_node(dev_dir: &Path, sys_drm_dir: &Path) -> bool {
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
    })
}

pub fn get_hostname() -> String {
    System::host_name()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "unknown".to_string())
}

pub const GPU_ENV_PASS_THROUGH: &[&str] = &[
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

/// Variables a Windows child needs to start (loader, temp dir, shell lookups); everything else is dropped.
pub const WINDOWS_ENV_PASS_THROUGH: &[&str] = &[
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

/// Clears the child's environment and sets the minimum every managed child gets:
/// `HOME`, a system-only `PATH`, and on Windows the pass-through list plus `USERPROFILE`.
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

pub fn apply_tesserax_env(
    cmd: &mut Command,
    paths: &Paths,
    budget_bytes: Option<u64>,
    loader_store: Option<&Path>,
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
    ] {
        if let Ok(val) = std::env::var(var) {
            cmd.env(var, val);
        }
    }
}

#[cfg(any(windows, test))]
async fn require_loader_owner(bin: &Path, home: &Path) -> Result<PathBuf> {
    use std::process::Stdio;
    use std::time::Duration;

    #[derive(Deserialize)]
    struct Surface {
        env: Vec<String>,
    }

    // Resolve the current junction once so the probe and launch target the same build.
    let bin = bin
        .canonicalize()
        .context("cannot resolve tesserax; pass its full path")?;
    let mut probe = Command::new(&bin);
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
    let surface: Surface =
        serde_json::from_slice(&output.stdout).context("invalid --cli-json output")?;
    anyhow::ensure!(
        surface
            .env
            .iter()
            .any(|name| name == "MODEL_LOADER_LOCAL_OWNER"),
        "--cli-json does not advertise MODEL_LOADER_LOCAL_OWNER"
    );
    Ok(bin)
}

pub(crate) async fn instance_command(
    bin: &Path,
    paths: &Paths,
    budget_bytes: u64,
    loader_store: Option<&Path>,
) -> Command {
    #[cfg(windows)]
    if let Some(store) = loader_store
        && let Some((_stream, session)) = crate::loader::windows::connect(store)
    {
        match require_loader_owner(bin, paths.root()).await {
            Ok(verified_bin) => {
                let mut cmd = Command::new(verified_bin);
                apply_tesserax_env(&mut cmd, paths, Some(budget_bytes), Some(store));
                cmd.env("MODEL_LOADER", crate::loader::LOADER_LOCAL_ADDR);
                cmd.env("MODEL_LOADER_LOCAL_OWNER", session.owner_id());
                cmd.env("MODEL_LOADER_LOCAL_TOKEN", session.token);
                return cmd;
            }
            Err(err) => eprintln!(
                "kindling: model-loader disabled for {}: {err:#}; upgrade tesserax to a build supporting MODEL_LOADER_LOCAL_OWNER",
                bin.display()
            ),
        }
    }
    #[cfg(windows)]
    let loader_store = None;
    let mut cmd = Command::new(bin);
    apply_tesserax_env(&mut cmd, paths, Some(budget_bytes), loader_store);
    cmd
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

#[cfg(unix)]
pub fn disk_free_bytes(path: &Path) -> u64 {
    let Ok(stat) = nix::sys::statvfs::statvfs(path) else {
        return 0;
    };
    let frsize = stat.fragment_size() as u128;
    let bavail = stat.blocks_available() as u128;
    (frsize * bavail).min(u64::MAX as u128) as u64
}

#[cfg(windows)]
pub fn disk_free_bytes(path: &Path) -> u64 {
    let Ok(abs) = std::path::absolute(path) else {
        return 0;
    };
    let disks = sysinfo::Disks::new_with_refreshed_list();
    longest_mount(
        &abs,
        disks
            .list()
            .iter()
            .map(|d| (d.mount_point(), d.available_space())),
    )
    .unwrap_or(0)
}

/// Picks the value of the mount point that is the longest prefix of `path`.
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_root(label: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "kindling-machine-test-{label}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn loader_probe_requires_successful_owner_advertisement() {
        let root = temp_root("loader-probe");
        let bin = root.join("tesserax");
        let current = root.join("current");
        std::os::unix::fs::symlink(&bin, &current).unwrap();
        for (json, status, supported) in [
            (r#"{"env":["MODEL_LOADER_LOCAL_TOKEN"]}"#, 0, false),
            (r#"{"env":["MODEL_LOADER_LOCAL_OWNER"]}"#, 1, false),
            (
                r#"{"env":["MODEL_LOADER_LOCAL_TOKEN","MODEL_LOADER_LOCAL_OWNER"]}"#,
                0,
                true,
            ),
        ] {
            fs::write(
                &bin,
                format!(
                    "#!/bin/sh\n[ \"$1\" = --cli-json ] || exit 2\necho '{json}'\nexit {status}\n"
                ),
            )
            .unwrap();
            crate::paths::set_mode(&bin, 0o700).unwrap();
            let resolved = require_loader_owner(&current, &root).await;
            assert_eq!(resolved.is_ok(), supported);
            if supported {
                assert_eq!(resolved.unwrap(), bin.canonicalize().unwrap());
            }
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn detect_backend_macos_arm64_returns_metal() {
        let root = temp_root("macos");
        let got = detect_backend_from_fs(
            "macos",
            "aarch64",
            &root.join("dev"),
            &root.join("sys"),
            &root.join("nvidia-smi"),
        );
        assert_eq!(got, "metal");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn detect_backend_linux_probes_cuda_rocm_intel_and_host() {
        let root = temp_root("linux");
        let dev = root.join("dev");
        let sys = root.join("sys");
        let smi = root.join("nvidia-smi");
        fs::create_dir_all(dev.join("dri")).unwrap();
        fs::create_dir_all(&sys).unwrap();

        // Empty Linux host => "host"
        assert_eq!(
            detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
            "host"
        );

        // Non-Intel DRM render node => still "host"
        fs::write(dev.join("dri/renderD128"), b"").unwrap();
        fs::create_dir_all(sys.join("renderD128/device")).unwrap();
        fs::write(sys.join("renderD128/device/vendor"), "0x1002\n").unwrap();
        assert_eq!(
            detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
            "host"
        );

        // Intel PCI vendor 0x8086 => "intel"
        fs::write(dev.join("dri/renderD129"), b"").unwrap();
        fs::create_dir_all(sys.join("renderD129/device")).unwrap();
        fs::write(sys.join("renderD129/device/vendor"), "0x8086\n").unwrap();
        assert_eq!(
            detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
            "intel"
        );

        // /dev/kfd takes precedence over Intel => "rocm"
        fs::write(dev.join("kfd"), b"").unwrap();
        assert_eq!(
            detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
            "rocm"
        );

        // /usr/bin/nvidia-smi => "cuda"
        fs::write(&smi, b"").unwrap();
        assert_eq!(
            detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
            "cuda"
        );
        fs::remove_file(&smi).unwrap();

        // /dev/nvidia0 => "cuda"
        fs::write(dev.join("nvidia0"), b"").unwrap();
        assert_eq!(
            detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
            "cuda"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn longest_mount_prefers_deepest_prefix() {
        let mounts = [
            (Path::new("/"), 1u64),
            (Path::new("/data"), 2),
            (Path::new("/data2"), 3),
        ];
        let pick = |p: &str| longest_mount(Path::new(p), mounts.iter().copied());
        assert_eq!(pick("/data/models/x"), Some(2));
        assert_eq!(pick("/data2/x"), Some(3));
        assert_eq!(pick("/other"), Some(1));
        assert_eq!(
            longest_mount(Path::new("/x"), std::iter::empty::<(&Path, u64)>()),
            None
        );
    }

    #[test]
    fn detect_backend_native_returns_known_value() {
        let backend = detect_backend_native();
        assert!(matches!(
            backend,
            "metal" | "cuda" | "rocm" | "intel" | "host"
        ));
    }

    #[test]
    fn base_env_sets_home_and_system_path_only() {
        let home = Path::new("kindling-home");
        let mut cmd = std::process::Command::new("x");
        apply_base_env(&mut cmd, home);
        let envs: std::collections::BTreeMap<_, _> = cmd
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_owned())))
            .collect();
        assert_eq!(envs["HOME"], home.as_os_str());
        #[cfg(unix)]
        assert_eq!(envs["PATH"], "/usr/bin:/bin");
        #[cfg(windows)]
        {
            assert_eq!(envs["USERPROFILE"], home.as_os_str());
            assert!(envs["PATH"].to_string_lossy().contains("System32"));
        }
        assert!(!envs.contains_key("HF_TOKEN"));
    }

    #[test]
    fn gpu_env_pass_through_includes_k8s_device_plugin_vars() {
        for var in [
            "CUDA_VISIBLE_DEVICES",
            "NVIDIA_VISIBLE_DEVICES",
            "NVIDIA_DRIVER_CAPABILITIES",
            "ROCR_VISIBLE_DEVICES",
            "HIP_VISIBLE_DEVICES",
            "HSA_OVERRIDE_GFX_VERSION",
        ] {
            assert!(
                GPU_ENV_PASS_THROUGH.contains(&var),
                "GPU_ENV_PASS_THROUGH missing {var}"
            );
        }
    }
}

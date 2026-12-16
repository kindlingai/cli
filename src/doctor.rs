use crate::components::{ComponentStatus, components_status};
use crate::control::{client_get_hf_token_status, client_get_status, is_socket_reachable};
use crate::install_origin::detect_install_origin;
use crate::local_state::is_linked;
use crate::machine::{
    detect_backend_native, disk_free_bytes, get_hostname, host_available_bytes,
    is_supported_backend, probe_machine,
};
use crate::models_cli::hf_token_status;
use crate::net::{self, to_net_inventory};
use crate::paths::{InstallMode, Paths, TokenProblem, system_user_name, token_problem};
use crate::proto::{GIB, LocalStatus, MachineInventory, NetInterface};
use crate::{DAEMON_VERSION, resolve_tesserax_bin_with_override, tesserax_version};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use sysinfo::{MemoryRefreshKind, RefreshKind, System};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorDaemonReport {
    pub running: bool,
    pub mode: String,
    pub linked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy: Option<String>,
    pub instances: usize,
    pub control_socket: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorTip {
    pub severity: String,
    pub check: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remediation: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorReport {
    pub daemon_version: String,
    pub expected_tesserax_version: String,
    pub install_origin: String,
    pub install_mode: String,
    pub state_dir: PathBuf,
    pub weights_dir: PathBuf,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub native_backend: String,
    pub gpu_supported: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device: Option<MachineInventory>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_free_bytes: Option<u64>,
    pub host_memory_bytes: u64,
    pub host_available_bytes: u64,
    pub disk_free_bytes: u64,
    pub memlock_unlimited: bool,
    pub interfaces: Vec<NetInterface>,
    pub rdma_devices: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tesserax_bin: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub python3_version: Option<String>,
    pub components: Vec<ComponentStatus>,
    pub hf_token_configured: bool,
    pub daemon: DoctorDaemonReport,
    pub tips: Vec<DoctorTip>,
}

pub async fn collect_doctor_report(
    paths: &Paths,
    tesserax_override: Option<&Path>,
) -> DoctorReport {
    let origin = detect_install_origin(paths);
    let native_backend = detect_backend_native().to_string();
    let tesserax_bin = resolve_tesserax_bin_with_override(paths, tesserax_override);

    let probe = match tesserax_bin.as_deref() {
        Some(bin) => tokio::time::timeout(Duration::from_secs(5), probe_machine(bin, paths))
            .await
            .ok()
            .and_then(|r| r.ok()),
        None => None,
    };

    let sys = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    let host_memory_bytes = probe
        .as_ref()
        .map(|p| p.inventory.host_memory_bytes)
        .filter(|&v| v > 0)
        .unwrap_or_else(|| sys.total_memory());
    let host_available = probe
        .as_ref()
        .map(|p| p.host_available_bytes)
        .filter(|&v| v > 0)
        .unwrap_or_else(host_available_bytes);

    let disk_probe_path = if paths.root().exists() {
        paths.root()
    } else {
        paths.root().parent().unwrap_or_else(|| Path::new("/"))
    };
    let disk_free = disk_free_bytes(disk_probe_path);

    let net_inv = to_net_inventory();
    let mut rdma_devices: Vec<String> = net_inv
        .interfaces
        .iter()
        .flat_map(|i| i.rdma.iter().cloned())
        .collect();
    rdma_devices.sort();
    rdma_devices.dedup();

    let components = components_status(paths);
    let python3_version = probe_python3_version().await;
    let hf_configured = match client_get_hf_token_status(&paths.control_sock_file()).await {
        Ok(st) => st.configured,
        Err(_) => hf_token_status(paths).configured,
    };
    let daemon = probe_daemon_status(paths).await;

    let effective_backend = probe
        .as_ref()
        .map(|p| p.inventory.backend.as_str())
        .unwrap_or(native_backend.as_str());
    let gpu_supported = probe
        .as_ref()
        .map(|p| p.supported)
        .unwrap_or_else(|| is_supported_backend(effective_backend));

    let mut tips = Vec::new();
    if tesserax_bin.is_none() {
        tips.push(DoctorTip {
            severity: "warn".to_string(),
            check: "tesserax".to_string(),
            message: "tesserax inference runtime is not installed yet.".to_string(),
            remediation: Some("Run: kindling system components install tesserax".to_string()),
        });
    }
    if !gpu_supported {
        tips.push(DoctorTip {
            severity: "warn".to_string(),
            check: "gpu".to_string(),
            message: format!(
                "No supported backend detected (backend={effective_backend}). Local inference requires CUDA, ROCm, Metal, Intel, or host (CPU) support."
            ),
            remediation: Some(
                "Verify GPU drivers (nvidia-smi / /dev/kfd / Intel DRM) or pass --backend if overriding."
                    .to_string(),
            ),
        });
    }
    if cfg!(target_os = "linux") && !rdma_devices.is_empty() && !net_inv.memlock_unlimited {
        tips.push(DoctorTip {
            severity: "warn".to_string(),
            check: "memlock".to_string(),
            message: "RLIMIT_MEMLOCK is not unlimited (required for RDMA transports).".to_string(),
            remediation: Some(
                "Set `memlock unlimited` in /etc/security/limits.conf or `LimitMEMLOCK=infinity` in systemd."
                    .to_string(),
            ),
        });
    }
    #[cfg(target_os = "linux")]
    if paths.install_mode() == InstallMode::User
        && linux_user_unit_installed()
        && let Some((user, false)) = probe_linux_user_linger().await
    {
        tips.push(DoctorTip {
            severity: "warn".to_string(),
            check: "linger".to_string(),
            message: "Systemd user linger is disabled; the Kindling service will stop on logout."
                .to_string(),
            remediation: Some(format!(
                "Run: loginctl enable-linger {user} (or with sudo if polkit denies it)."
            )),
        });
    }
    #[cfg(target_os = "linux")]
    if let Some(tip) = restart_backoff_tip(paths).await {
        tips.push(tip);
    }
    if disk_free > 0 && disk_free < 10 * GIB {
        tips.push(DoctorTip {
            severity: "warn".to_string(),
            check: "disk".to_string(),
            message: format!(
                "Low free disk space ({}) in {}.",
                format_bytes(disk_free),
                paths.root().display()
            ),
            remediation: Some(
                "Free space or remove unused cached models with `kindling models ls` and `kindling models rm <repo>`."
                    .to_string(),
            ),
        });
    }
    if python3_version.is_none() {
        tips.push(DoctorTip {
            severity: "info".to_string(),
            check: "python3".to_string(),
            message: "Python 3 not found on PATH (needed for `kindling bench` / Realmark)."
                .to_string(),
            remediation: Some(
                "Install Python 3 or pass `--python <path>` when running `kindling bench`."
                    .to_string(),
            ),
        });
    }
    if !hf_configured {
        tips.push(DoctorTip {
            severity: "info".to_string(),
            check: "hf_token".to_string(),
            message: "No Hugging Face token configured (only needed for gated models).".to_string(),
            remediation: Some("Run: kindling models hf-token set".to_string()),
        });
    }
    if let Some(problem) = token_problem(paths) {
        tips.push(token_tip(paths, problem));
    }
    if !daemon.running {
        tips.push(DoctorTip {
            severity: "info".to_string(),
            check: "daemon".to_string(),
            message: "Kindling background daemon is not running.".to_string(),
            remediation: Some(
                "Run `kindling serve <model> -d` or `kindling system daemon run` to start local serving."
                    .to_string(),
            ),
        });
    }

    DoctorReport {
        daemon_version: DAEMON_VERSION.to_string(),
        expected_tesserax_version: tesserax_version().to_string(),
        install_origin: origin.as_str().to_string(),
        install_mode: paths.install_mode().as_str().to_string(),
        state_dir: paths.root().to_path_buf(),
        weights_dir: paths.recipes_dir(),
        hostname: get_hostname(),
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        native_backend,
        gpu_supported,
        device: probe.as_ref().map(|p| p.inventory.clone()),
        device_free_bytes: probe.as_ref().and_then(|p| p.device_free_bytes),
        host_memory_bytes,
        host_available_bytes: host_available,
        disk_free_bytes: disk_free,
        memlock_unlimited: net::memlock_unlimited(),
        interfaces: net_inv.interfaces,
        rdma_devices,
        tesserax_bin,
        python3_version,
        components,
        hf_token_configured: hf_configured,
        daemon,
        tips,
    }
}

/// The daemon reads `<state>/token` as its own user; a token it cannot read leaves it standalone
/// while Portal shows the machine as never seen.
fn token_tip(paths: &Paths, problem: TokenProblem) -> DoctorTip {
    let token = paths.token_file();
    let user = system_user_name();
    let (message, remediation) = match problem {
        TokenProblem::WrongOwner { .. } if paths.install_mode() == InstallMode::System => (
            format!(
                "{} is not owned by {user}, so the daemon cannot read it and runs standalone.",
                token.display()
            ),
            format!("Run: sudo chown {user}:{user} {}", token.display()),
        ),
        TokenProblem::WrongOwner { .. } => (
            format!(
                "{} is owned by another user, so the daemon cannot read it and runs standalone.",
                token.display()
            ),
            format!("Run: sudo chown $(id -un) {}", token.display()),
        ),
        TokenProblem::Unreadable => (
            format!(
                "{} is not readable by its owner, so the daemon runs standalone.",
                token.display()
            ),
            format!("Run: chmod 600 {}", token.display()),
        ),
    };
    DoctorTip {
        severity: "error".to_string(),
        check: "token".to_string(),
        message,
        remediation: Some(remediation),
    }
}

async fn probe_python3_version() -> Option<String> {
    let output = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::process::Command::new(crate::bench_cli::DEFAULT_PYTHON_BIN)
            .arg("--version")
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !stdout.is_empty() {
        return Some(stdout);
    }
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if !stderr.is_empty() {
        Some(stderr)
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
fn user_unit_path() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".config"))
        })
        .map(|d| d.join("systemd").join("user").join("kindling.service"))
}

#[cfg(target_os = "linux")]
fn linux_user_unit_installed() -> bool {
    user_unit_path().is_some_and(|p| p.exists())
}

/// Older installers wrote these keys even on systemd < 254 (Ubuntu 22.04 ships 249).
#[cfg(any(target_os = "linux", test))]
fn restart_backoff_tip_for(
    mode: InstallMode,
    files: &[(PathBuf, String)],
    version_output: &str,
) -> Option<DoctorTip> {
    let mut fields = version_output.lines().next()?.split_whitespace();
    let (name, major) = (fields.next()?, fields.next()?);
    if name != "systemd" || !major.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let version = major.parse::<u32>().ok()?;
    if version >= 254 {
        return None;
    }
    let mut targets = Vec::new();
    for (path, text) in files {
        if text.lines().any(|line| {
            line.split_once('=')
                .is_some_and(|(key, _)| matches!(key.trim(), "RestartSteps" | "RestartMaxDelaySec"))
        }) {
            targets.push(format!("'{}'", path.to_str()?.replace('\'', "'\\''")));
        }
    }
    if targets.is_empty() {
        return None;
    }
    let (sudo, user) = match mode {
        InstallMode::System => ("sudo ", ""),
        InstallMode::User => ("", "--user "),
    };
    Some(DoctorTip {
        severity: "info".to_string(),
        check: "restart_backoff".to_string(),
        message: format!(
            "systemd {version} ignores RestartSteps and RestartMaxDelaySec in the Kindling service. They require systemd 254. To clear the warnings, back up the affected files and remove only those settings. No restart or relink is needed."
        ),
        remediation: Some(format!(
            "Run: {sudo}sed -i.bak-$$ -e '/^[[:space:]]*RestartSteps[[:space:]]*=/d' -e '/^[[:space:]]*RestartMaxDelaySec[[:space:]]*=/d' {} && {sudo}systemctl {user}daemon-reload",
            targets.join(" ")
        )),
    })
}

#[cfg(target_os = "linux")]
async fn restart_backoff_tip(paths: &Paths) -> Option<DoctorTip> {
    let mode = paths.install_mode();
    let unit = match mode {
        InstallMode::System => PathBuf::from(crate::uninstall::LINUX_SYSTEM_SERVICE_PATH),
        InstallMode::User => user_unit_path()?,
    };
    let mut files = vec![(unit.clone(), fs::read_to_string(&unit).ok()?)];
    if let Ok(entries) = fs::read_dir(unit.with_extension("service.d")) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "conf")
                && entry.file_type().is_ok_and(|ty| ty.is_file())
                && let Ok(text) = fs::read_to_string(&path)
            {
                files.push((path, text));
            }
        }
    }
    let output = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::process::Command::new("systemctl")
            .arg("--version")
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    restart_backoff_tip_for(mode, &files, &String::from_utf8_lossy(&output.stdout))
}

#[cfg(target_os = "linux")]
async fn probe_linux_user_linger() -> Option<(String, bool)> {
    let user = nix::unistd::User::from_uid(nix::unistd::geteuid())
        .ok()
        .flatten()?
        .name;
    let output = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::process::Command::new("loginctl")
            .args(["show-user", &user, "-p", "Linger", "--value"])
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&output.stdout)
        .trim()
        .to_ascii_lowercase();
    match raw.as_str() {
        "yes" => Some((user, true)),
        "no" => Some((user, false)),
        _ => None,
    }
}

async fn probe_daemon_status(paths: &Paths) -> DoctorDaemonReport {
    let sock = paths.control_sock_file();
    if is_socket_reachable(&sock).await
        && let Ok(st) = client_get_status(&sock).await
    {
        return DoctorDaemonReport {
            running: true,
            mode: st.mode,
            linked: st.linked,
            pid: Some(st.pid),
            proxy: Some(format!("{}:{}", st.settings.bind, st.settings.port)),
            instances: st.instances.len(),
            control_socket: sock,
        };
    }

    // Fallback to TCP /kindling/status if port file exists.
    if let Ok(raw_port) = fs::read_to_string(paths.port_file())
        && let Ok(port) = raw_port.trim().parse::<u16>()
        && let Ok(client) = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
        && let Ok(resp) = client
            .get(format!("http://127.0.0.1:{port}/kindling/status"))
            .send()
            .await
        && resp.status().is_success()
        && let Ok(st) = resp.json::<LocalStatus>().await
    {
        return DoctorDaemonReport {
            running: true,
            mode: if st.linked {
                "portal".to_string()
            } else {
                "standalone".to_string()
            },
            linked: st.linked,
            pid: None,
            proxy: Some(format!("{}:{}", st.settings.bind, st.settings.port)),
            instances: st.instances.len(),
            control_socket: sock,
        };
    }

    let linked = is_linked(paths);
    DoctorDaemonReport {
        running: false,
        mode: if linked {
            "portal".to_string()
        } else {
            "standalone".to_string()
        },
        linked,
        pid: None,
        proxy: None,
        instances: 0,
        control_socket: sock,
    }
}

pub fn format_doctor_report(report: &DoctorReport) -> String {
    let mut lines = Vec::new();
    lines.push(format!(
        "Kindling {} (origin: {}, mode: {})",
        report.daemon_version, report.install_origin, report.install_mode
    ));
    lines.push(format!("State dir: {}", report.state_dir.display()));
    lines.push(format!(
        "Host: {} ({} / {})",
        report.hostname, report.os, report.arch
    ));
    lines.push(format!(
        "Backend: {} (supported: {})",
        report.native_backend,
        if report.gpu_supported { "yes" } else { "no" }
    ));

    if let Some(ref dev) = report.device {
        let free_str = report
            .device_free_bytes
            .map(|b| format!(", {} free", format_bytes(b)))
            .unwrap_or_default();
        let driver = if dev.driver.is_empty() {
            String::new()
        } else {
            format!(", driver {}", dev.driver)
        };
        let arch = if dev.device_arch.is_empty() {
            String::new()
        } else {
            format!(" [{}]", dev.device_arch)
        };
        lines.push(format!(
            "Device: {}{} ({}{free_str}{driver}, unified: {})",
            dev.device,
            arch,
            format_bytes(dev.device_memory_bytes),
            if dev.shares_host_memory { "yes" } else { "no" }
        ));
    }

    lines.push(format!(
        "Memory: {} total, {} available",
        format_bytes(report.host_memory_bytes),
        format_bytes(report.host_available_bytes)
    ));
    lines.push(format!(
        "Disk free: {}",
        format_bytes(report.disk_free_bytes)
    ));
    lines.push(format!("Weights cache: {}", report.weights_dir.display()));
    lines.push(format!(
        "Memlock unlimited: {}",
        if report.memlock_unlimited {
            "yes"
        } else {
            "no"
        }
    ));

    if report.rdma_devices.is_empty() {
        lines.push("RDMA devices: none".to_string());
    } else {
        lines.push(format!("RDMA devices: {}", report.rdma_devices.join(", ")));
    }

    if !report.interfaces.is_empty() {
        let iface_summary: Vec<String> = report
            .interfaces
            .iter()
            .map(|i| {
                let rdma = if i.rdma.is_empty() {
                    String::new()
                } else {
                    format!(" [rdma: {}]", i.rdma.join(","))
                };
                format!("{} ({}){}", i.name, i.addrs.join(", "), rdma)
            })
            .collect();
        lines.push(format!("Network: {}", iface_summary.join("; ")));
    }

    lines.push(format!(
        "Tesserax: {}",
        report
            .tesserax_bin
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "not installed".to_string())
    ));
    lines.push(format!(
        "Python 3: {}",
        report
            .python3_version
            .as_deref()
            .unwrap_or("not found (optional; required for kindling bench)")
    ));

    let installed_components: Vec<String> = report
        .components
        .iter()
        .filter(|c| c.active_version.is_some())
        .map(|c| format!("{}@{}", c.name, c.active_version.as_deref().unwrap_or("-")))
        .collect();
    if installed_components.is_empty() {
        lines.push("Components: none cached".to_string());
    } else {
        lines.push(format!("Components: {}", installed_components.join(", ")));
    }

    lines.push(format!(
        "HF token: {}",
        if report.hf_token_configured {
            "configured"
        } else {
            "not set"
        }
    ));

    if report.daemon.running {
        lines.push(format!(
            "Daemon: running (mode: {}, proxy: {}, instances: {})",
            report.daemon.mode,
            report.daemon.proxy.as_deref().unwrap_or("-"),
            report.daemon.instances
        ));
    } else {
        lines.push(format!("Daemon: stopped (mode: {})", report.daemon.mode));
    }

    if !report.tips.is_empty() {
        lines.push(String::new());
        lines.push("Checks and recommendations:".to_string());
        for tip in &report.tips {
            lines.push(format!(
                "  [{}] {}: {}",
                tip.severity.to_uppercase(),
                tip.check,
                tip.message
            ));
            if let Some(ref rem) = tip.remediation {
                lines.push(format!("         -> {rem}"));
            }
        }
    }

    lines.join("\n")
}

pub fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB_F: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB_F {
        format!("{:.2} GiB", b / GIB_F)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    #[tokio::test]
    async fn doctor_collects_structured_report_without_tesserax() {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("kindling-doctor-test-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let paths = Paths::with_root(dir.clone(), InstallMode::User);
        paths.ensure_layout().unwrap();

        let report = collect_doctor_report(&paths, Some(Path::new("/nonexistent/tesserax"))).await;
        assert_eq!(report.os, std::env::consts::OS);
        assert_eq!(report.arch, std::env::consts::ARCH);
        assert!(!report.daemon.running);
        assert_eq!(report.daemon.mode, "standalone");

        let json_str = serde_json::to_string_pretty(&report).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed["os"], std::env::consts::OS);
        assert_eq!(parsed["daemon"]["running"], false);

        let text = format_doctor_report(&report);
        assert!(text.contains("Backend:"));
        assert!(text.contains("Daemon: stopped"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn doctor_flags_token_its_owner_cannot_read() {
        use std::os::unix::fs::PermissionsExt;
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("kindling-doctor-token-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let paths = Paths::with_root(dir.clone(), InstallMode::User);
        paths.ensure_layout().unwrap();
        fs::write(paths.token_file(), "kdm_token\n").unwrap();
        fs::set_permissions(paths.token_file(), fs::Permissions::from_mode(0o000)).unwrap();

        // Root ignores mode bits, so the unreadable case only exists for unprivileged runs.
        if fs::File::open(paths.token_file()).is_err() {
            let report =
                collect_doctor_report(&paths, Some(Path::new("/nonexistent/tesserax"))).await;
            let tip = report.tips.iter().find(|t| t.check == "token").unwrap();
            assert_eq!(tip.severity, "error");
            assert!(tip.remediation.as_deref().unwrap().contains("chmod 600"));
        }

        fs::set_permissions(paths.token_file(), fs::Permissions::from_mode(0o600)).unwrap();
        let report = collect_doctor_report(&paths, Some(Path::new("/nonexistent/tesserax"))).await;
        assert!(report.tips.iter().all(|t| t.check != "token"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn backoff_advice_only_for_unsupported_settings_on_old_systemd() {
        let path = PathBuf::from("/etc/systemd/system/kindling.service");
        let files = [(path.clone(), "[Service]\nRestartSteps=10\n".to_string())];
        for version in [
            "systemd 254",
            "systemd 255",
            "systemd abc",
            "systemd +249",
            "",
        ] {
            assert!(restart_backoff_tip_for(InstallMode::System, &files, version).is_none());
        }
        let version = "systemd 249 (249.11-0ubuntu3.12)\n+PAM\n";
        let tip = restart_backoff_tip_for(InstallMode::System, &files, version).unwrap();
        let cmd = tip.remediation.unwrap();
        assert!(cmd.contains("sudo sed") && cmd.ends_with("sudo systemctl daemon-reload"));
        let clean = [(
            path,
            "[Service]\n#RestartSteps=10\nRestartSec=2\n".to_string(),
        )];
        assert!(restart_backoff_tip_for(InstallMode::System, &clean, version).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn backoff_repair_preserves_other_settings_and_backs_up_affected_files() {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("user's unit-{}-{n}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let unit = dir.join("kindling.service");
        let dropin = dir.join("custom.conf");
        let files = [
            (
                unit.clone(),
                "[Service]\nRestartSteps=10\nRestartSec=2\n".to_string(),
            ),
            (
                dropin.clone(),
                "[Service]\n  RestartMaxDelaySec = 60\n# mine\n".to_string(),
            ),
        ];
        for (path, text) in &files {
            fs::write(path, text).unwrap();
        }
        let tip = restart_backoff_tip_for(InstallMode::User, &files, "systemd 249").unwrap();
        let cmd = tip.remediation.unwrap();
        let repair = cmd
            .strip_prefix("Run: ")
            .unwrap()
            .strip_suffix(" && systemctl --user daemon-reload")
            .unwrap();
        assert!(!repair.contains("sudo"));
        assert!(
            std::process::Command::new("sh")
                .args(["-c", repair])
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(
            fs::read_to_string(unit).unwrap(),
            "[Service]\nRestartSec=2\n"
        );
        assert_eq!(fs::read_to_string(dropin).unwrap(), "[Service]\n# mine\n");
        for (path, original) in files {
            let prefix = format!("{}.bak-", path.display());
            let backup = fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .map(|entry| entry.path())
                .find(|p| p.to_string_lossy().starts_with(&prefix))
                .unwrap();
            assert_eq!(fs::read_to_string(backup).unwrap(), original);
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn token_tip_names_the_service_user_for_system_installs() {
        let paths = Paths::with_root(PathBuf::from("/var/lib/kindling"), InstallMode::System);
        let tip = token_tip(
            &paths,
            TokenProblem::WrongOwner {
                owner_uid: 0,
                expected_uid: 999,
            },
        );
        let user = system_user_name();
        let token = Path::new("/var/lib/kindling").join("token");
        assert!(tip.message.contains(&format!("not owned by {user}")));
        assert!(
            tip.remediation
                .unwrap()
                .contains(&format!("sudo chown {user}:{user} {}", token.display()))
        );
    }
}

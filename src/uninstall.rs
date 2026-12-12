use crate::paths::InstallMode;
use anyhow::{Context, Result, bail};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const LINUX_SYSTEM_SERVICE_PATH: &str = "/etc/systemd/system/kindling.service";
pub const LINUX_SYSTEM_STATE_DIR: &str = "/var/lib/kindling";
pub const MACOS_SYSTEM_PLIST_PATH: &str = "/Library/LaunchDaemons/dev.kindlingai.kindling.plist";
pub const MACOS_SYSTEM_STATE_DIR: &str = "/Library/Application Support/Kindling";
pub const MACOS_PLIST_NAME: &str = "dev.kindlingai.kindling.plist";
pub const SYSTEM_BIN_LINK: &str = "/usr/local/bin/kindling";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    Linux,
    MacOs,
    Windows,
}

impl Platform {
    pub fn current() -> Self {
        #[cfg(target_os = "macos")]
        {
            Self::MacOs
        }
        #[cfg(windows)]
        {
            Self::Windows
        }
        #[cfg(not(any(target_os = "macos", windows)))]
        {
            Self::Linux
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostEnv {
    pub platform: Platform,
    pub home: Option<PathBuf>,
    pub xdg_data_home: Option<PathBuf>,
    pub xdg_config_home: Option<PathBuf>,
    pub uid: u32,
    pub euid: u32,
    pub effective_user: Option<String>,
}

impl HostEnv {
    pub fn current() -> Self {
        #[cfg(unix)]
        let (uid, euid, effective_user) = (
            nix::unistd::getuid().as_raw(),
            nix::unistd::geteuid().as_raw(),
            nix::unistd::User::from_uid(nix::unistd::geteuid())
                .ok()
                .flatten()
                .map(|u| u.name),
        );
        // Windows has no uid; euid must not be 0 so `resolve_mode` never reads it as root.
        #[cfg(windows)]
        let (uid, euid, effective_user) = (1, 1, None);

        let home = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let xdg_data_home = std::env::var_os("XDG_DATA_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let xdg_config_home = std::env::var_os("XDG_CONFIG_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);

        Self {
            platform: Platform::current(),
            home,
            xdg_data_home,
            xdg_config_home,
            uid,
            euid,
            effective_user,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub ignore_failure: bool,
}

impl CommandSpec {
    pub fn new(program: impl Into<String>, args: &[&str], ignore_failure: bool) -> Self {
        Self {
            program: program.into(),
            args: args.iter().map(|s| (*s).to_string()).collect(),
            ignore_failure,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UninstallPlan {
    pub mode: InstallMode,
    pub platform: Platform,
    pub pre_remove_commands: Vec<CommandSpec>,
    pub service_file: PathBuf,
    pub post_remove_commands: Vec<CommandSpec>,
    pub bin_link: PathBuf,
    pub state_dir: PathBuf,
    pub purge: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UninstallReport {
    pub service_file_removed: bool,
    pub bin_link_removed: bool,
    pub state_dir_purged: bool,
    pub state_dir: PathBuf,
}

pub trait CommandRunner {
    fn run(&self, cmd: &CommandSpec) -> Result<()>;
}

pub struct OsCommandRunner;

impl CommandRunner for OsCommandRunner {
    fn run(&self, cmd: &CommandSpec) -> Result<()> {
        let output = match Command::new(&cmd.program).args(&cmd.args).output() {
            Ok(out) => out,
            Err(err) if err.kind() == io::ErrorKind::NotFound && cmd.ignore_failure => {
                return Ok(());
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to run {} {:?}", cmd.program, cmd.args));
            }
        };

        if output.status.success() || cmd.ignore_failure {
            return Ok(());
        }

        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "{} {:?} exited with {}: {}",
            cmd.program,
            cmd.args,
            output.status,
            stderr.trim()
        );
    }
}

/// Resolves whether to uninstall the system service or the user service.
pub fn resolve_mode(env: &HostEnv, force_system: bool, force_user: bool) -> InstallMode {
    if force_system {
        return InstallMode::System;
    }
    if force_user {
        return InstallMode::User;
    }
    if env.euid == 0 {
        return InstallMode::System;
    }
    match env.platform {
        Platform::Windows => crate::paths::detect_install_mode(),
        Platform::Linux => {
            if env.effective_user.as_deref() == Some("kindling") {
                return InstallMode::System;
            }
            let sys_exists = Path::new(LINUX_SYSTEM_SERVICE_PATH).exists();
            let user_exists = user_linux_service_path(env).is_some_and(|p| p.exists());
            if sys_exists && !user_exists {
                InstallMode::System
            } else {
                InstallMode::User
            }
        }
        Platform::MacOs => {
            if env.effective_user.as_deref() == Some("_kindling") {
                return InstallMode::System;
            }
            let sys_exists = Path::new(MACOS_SYSTEM_PLIST_PATH).exists();
            let user_exists = user_macos_plist_path(env).is_some_and(|p| p.exists());
            if sys_exists && !user_exists {
                InstallMode::System
            } else {
                InstallMode::User
            }
        }
    }
}

fn user_linux_service_path(env: &HostEnv) -> Option<PathBuf> {
    if let Some(ref cfg) = env.xdg_config_home {
        return Some(cfg.join("systemd/user/kindling.service"));
    }
    env.home
        .as_ref()
        .map(|h| h.join(".config/systemd/user/kindling.service"))
}

fn user_linux_state_dir(env: &HostEnv) -> Result<PathBuf> {
    if let Some(ref data) = env.xdg_data_home {
        return Ok(data.join("kindling"));
    }
    let home = env
        .home
        .as_ref()
        .context("HOME is not set; pass --state-dir explicitly")?;
    Ok(home.join(".local/share/kindling"))
}

fn user_macos_plist_path(env: &HostEnv) -> Option<PathBuf> {
    env.home
        .as_ref()
        .map(|h| h.join("Library/LaunchAgents").join(MACOS_PLIST_NAME))
}

fn user_macos_state_dir(env: &HostEnv) -> Result<PathBuf> {
    let home = env
        .home
        .as_ref()
        .context("HOME is not set; pass --state-dir explicitly")?;
    Ok(home.join("Library/Application Support/Kindling"))
}

fn user_bin_link(env: &HostEnv) -> Result<PathBuf> {
    let home = env
        .home
        .as_ref()
        .context("HOME is not set; cannot resolve ~/.local/bin/kindling")?;
    Ok(home.join(".local/bin/kindling"))
}

/// Builds the full uninstall plan matching `portal/src/install.sh` and `daemon/src/paths.rs`.
pub fn build_plan(
    env: &HostEnv,
    mode: InstallMode,
    state_dir_override: Option<PathBuf>,
    purge: bool,
) -> Result<UninstallPlan> {
    match (env.platform, mode) {
        (Platform::Windows, _) => {
            let (task, scope) = match mode {
                InstallMode::System => ("KindlingSystem", "Machine"),
                InstallMode::User => ("Kindling", "User"),
            };
            let state_dir = match state_dir_override {
                Some(dir) => dir,
                None => crate::paths::default_state_dir(mode)?,
            };
            // PowerShell closes a '...' string at ASCII and curly single quotes alike.
            let current = format!("{}\\current", state_dir.display())
                .chars()
                .flat_map(|c| {
                    let n = if "'\u{2018}\u{2019}\u{201a}\u{201b}".contains(c) {
                        2
                    } else {
                        1
                    };
                    std::iter::repeat_n(c, n)
                })
                .collect::<String>();
            let script = format!(
                "$s='{scope}'; $d='{current}'; [Environment]::SetEnvironmentVariable('Path', (([Environment]::GetEnvironmentVariable('Path',$s) -split ';') -ne $d) -join ';', $s)"
            );
            Ok(UninstallPlan {
                mode,
                platform: env.platform,
                pre_remove_commands: vec![
                    CommandSpec::new("schtasks", &["/End", "/TN", task], true),
                    CommandSpec::new("schtasks", &["/Delete", "/TN", task, "/F"], true),
                ],
                // Empty paths read as "not present" in the remove helpers below.
                service_file: PathBuf::new(),
                post_remove_commands: vec![CommandSpec::new(
                    "powershell",
                    &["-NoProfile", "-Command", &script],
                    true,
                )],
                bin_link: PathBuf::new(),
                state_dir,
                purge,
            })
        }
        (Platform::Linux, InstallMode::System) => Ok(UninstallPlan {
            mode,
            platform: env.platform,
            pre_remove_commands: vec![CommandSpec::new(
                "systemctl",
                &["disable", "--now", "kindling"],
                true,
            )],
            service_file: PathBuf::from(LINUX_SYSTEM_SERVICE_PATH),
            post_remove_commands: vec![CommandSpec::new("systemctl", &["daemon-reload"], true)],
            bin_link: PathBuf::from(SYSTEM_BIN_LINK),
            state_dir: state_dir_override.unwrap_or_else(|| PathBuf::from(LINUX_SYSTEM_STATE_DIR)),
            purge,
        }),
        (Platform::Linux, InstallMode::User) => {
            let service_file = user_linux_service_path(env)
                .context("HOME is not set; cannot resolve systemd user unit path")?;
            let bin_link = user_bin_link(env)?;
            let state_dir = match state_dir_override {
                Some(dir) => dir,
                None => user_linux_state_dir(env)?,
            };
            Ok(UninstallPlan {
                mode,
                platform: env.platform,
                pre_remove_commands: vec![CommandSpec::new(
                    "systemctl",
                    &["--user", "disable", "--now", "kindling"],
                    true,
                )],
                service_file,
                post_remove_commands: vec![CommandSpec::new(
                    "systemctl",
                    &["--user", "daemon-reload"],
                    true,
                )],
                bin_link,
                state_dir,
                purge,
            })
        }
        (Platform::MacOs, InstallMode::System) => Ok(UninstallPlan {
            mode,
            platform: env.platform,
            pre_remove_commands: vec![CommandSpec::new(
                "launchctl",
                &["bootout", "system", MACOS_SYSTEM_PLIST_PATH],
                true,
            )],
            service_file: PathBuf::from(MACOS_SYSTEM_PLIST_PATH),
            post_remove_commands: Vec::new(),
            bin_link: PathBuf::from(SYSTEM_BIN_LINK),
            state_dir: state_dir_override.unwrap_or_else(|| PathBuf::from(MACOS_SYSTEM_STATE_DIR)),
            purge,
        }),
        (Platform::MacOs, InstallMode::User) => {
            let service_file = user_macos_plist_path(env)
                .context("HOME is not set; cannot resolve LaunchAgent plist path")?;
            let plist_str = service_file.to_string_lossy().into_owned();
            let gui_domain = format!("gui/{}", env.uid);
            let bin_link = user_bin_link(env)?;
            let state_dir = match state_dir_override {
                Some(dir) => dir,
                None => user_macos_state_dir(env)?,
            };
            Ok(UninstallPlan {
                mode,
                platform: env.platform,
                pre_remove_commands: vec![CommandSpec {
                    program: "launchctl".to_string(),
                    args: vec!["bootout".to_string(), gui_domain, plist_str],
                    ignore_failure: true,
                }],
                service_file,
                post_remove_commands: Vec::new(),
                bin_link,
                state_dir,
                purge,
            })
        }
    }
}

/// Executes an `UninstallPlan` using the provided `CommandRunner`.
pub fn execute_plan(plan: &UninstallPlan, runner: &dyn CommandRunner) -> Result<UninstallReport> {
    for cmd in &plan.pre_remove_commands {
        runner.run(cmd)?;
    }

    let service_file_removed = remove_file_if_present(&plan.service_file, plan.mode)?;

    for cmd in &plan.post_remove_commands {
        runner.run(cmd)?;
    }

    let bin_link_removed = remove_kindling_symlink(&plan.bin_link, &plan.state_dir, plan.mode)?;

    let state_dir_purged = if plan.purge {
        #[cfg(windows)]
        move_running_exe_aside(&plan.state_dir);
        remove_dir_if_present(&plan.state_dir, plan.mode)?
    } else {
        false
    };

    Ok(UninstallReport {
        service_file_removed,
        bin_link_removed,
        state_dir_purged,
        state_dir: plan.state_dir.clone(),
    })
}

/// A running exe can be renamed but not deleted, so move ours out of the state dir before it is purged.
#[cfg(windows)]
fn move_running_exe_aside(state_dir: &Path) {
    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    // NTFS paths are case-insensitive.
    let inside = exe
        .to_string_lossy()
        .to_lowercase()
        .starts_with(&state_dir.to_string_lossy().to_lowercase());
    if inside {
        let aside =
            std::env::temp_dir().join(format!("kindling-uninstall-{}.exe", std::process::id()));
        let _ = fs::rename(&exe, aside);
    }
}

fn remove_file_if_present(path: &Path, mode: InstallMode) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => match fs::remove_file(path) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
                bail!("{}", permission_hint(path, mode));
            }
            Err(err) => Err(err).with_context(|| format!("failed to remove {}", path.display())),
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            bail!("{}", permission_hint(path, mode));
        }
        Err(err) => Err(err).with_context(|| format!("failed to stat {}", path.display())),
    }
}

/// Removes `bin_link` only if it is a symlink pointing to `kindling` (or inside `state_dir`).
fn remove_kindling_symlink(bin_link: &Path, state_dir: &Path, mode: InstallMode) -> Result<bool> {
    let meta = match fs::symlink_metadata(bin_link) {
        Ok(m) => m,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            bail!("{}", permission_hint(bin_link, mode));
        }
        Err(err) => {
            return Err(err).with_context(|| format!("failed to stat {}", bin_link.display()));
        }
    };

    if !meta.file_type().is_symlink() {
        return Ok(false);
    }

    let target = fs::read_link(bin_link)
        .with_context(|| format!("failed to read symlink {}", bin_link.display()))?;
    let points_to_kindling = target.starts_with(state_dir)
        || target
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == "kindling");
    if !points_to_kindling {
        return Ok(false);
    }

    match fs::remove_file(bin_link) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            bail!("{}", permission_hint(bin_link, mode));
        }
        Err(err) => Err(err).with_context(|| format!("failed to remove {}", bin_link.display())),
    }
}

fn remove_dir_if_present(dir: &Path, mode: InstallMode) -> Result<bool> {
    match fs::symlink_metadata(dir) {
        Ok(_) => match fs::remove_dir_all(dir) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
                bail!("{}", permission_hint(dir, mode));
            }
            Err(err) => Err(err).with_context(|| format!("failed to remove {}", dir.display())),
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            bail!("{}", permission_hint(dir, mode));
        }
        Err(err) => Err(err).with_context(|| format!("failed to stat {}", dir.display())),
    }
}

fn permission_hint(path: &Path, mode: InstallMode) -> String {
    if mode == InstallMode::System {
        let how = if cfg!(windows) {
            "run from an elevated PowerShell: kindling uninstall --system"
        } else {
            "run: sudo kindling uninstall --system"
        };
        format!(
            "permission denied for {}. For a system install, {how}",
            path.display()
        )
    } else {
        format!("permission denied for {}", path.display())
    }
}

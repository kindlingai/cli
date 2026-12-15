use anyhow::{Context, Result};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

pub const WEIGHTS_DIR_ENV: &str = "KINDLING_WEIGHTS_DIR";
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallMode {
    System,
    User,
}

impl InstallMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Paths {
    root: PathBuf,
    install_mode: InstallMode,
}

impl Paths {
    pub fn resolve(override_dir: Option<PathBuf>) -> Result<Self> {
        let install_mode = detect_install_mode();
        let root = match override_dir {
            Some(dir) => dir,
            None => default_state_dir(install_mode)?,
        };
        Ok(Self { root, install_mode })
    }

    /// Resolves state dir for CLI commands that inspect a running or installed daemon
    /// (`status`, `auth whoami`, `logs`): respects explicit `--state-dir`, otherwise checks the
    /// user state dir (`port`, `daemon.log`, or non-empty `instances/`) first and falls
    /// back to the system state dir when `<system>/port` or `<system>/daemon.log` exists.
    pub fn resolve_cli_state_dir(explicit: Option<PathBuf>) -> Result<Self> {
        let detected_mode = detect_install_mode();
        if let Some(dir) = explicit {
            return Ok(Self {
                root: dir,
                install_mode: detected_mode,
            });
        }
        let system_dir = default_state_dir(InstallMode::System)?;
        if detected_mode == InstallMode::System {
            return Ok(Self {
                root: system_dir,
                install_mode: InstallMode::System,
            });
        }
        let user_dir = default_state_dir(InstallMode::User)?;
        Ok(resolve_client_paths(
            None,
            user_dir,
            system_dir,
            detected_mode,
        ))
    }

    /// Paths for commands that run `tesserax` as the invoking user (foreground `serve`, `run`).
    /// A fallback to the daemon's system state dir stays only while this user can write its
    /// recipe cache; otherwise weights and headers go to the user's own state dir instead of
    /// failing on files owned by the service user.
    pub fn for_local_run(self) -> Result<Self> {
        let user_dir = default_state_dir(InstallMode::User)?;
        Ok(local_run_paths(self, detect_install_mode(), user_dir))
    }

    pub fn with_root(root: PathBuf, install_mode: InstallMode) -> Self {
        Self { root, install_mode }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn install_mode(&self) -> InstallMode {
        self.install_mode
    }

    pub fn token_file(&self) -> PathBuf {
        self.root.join("token")
    }

    pub fn machine_id_file(&self) -> PathBuf {
        self.root.join("machine_id")
    }

    pub fn hf_token_file(&self) -> PathBuf {
        self.root.join("hf_token")
    }

    pub fn weights_dir_file(&self) -> PathBuf {
        self.root.join("weights_dir")
    }

    /// Returns the configured external Tessera recipes/weights cache directory and its source
    /// (`"env"` for `KINDLING_WEIGHTS_DIR`, `"config"` for `<state>/weights_dir`), if any.
    pub fn configured_weights_dir(&self) -> Option<(PathBuf, &'static str)> {
        if let Ok(env_val) = std::env::var(WEIGHTS_DIR_ENV) {
            let trimmed = env_val.trim();
            if !trimmed.is_empty() {
                return Some((PathBuf::from(trimmed), "env"));
            }
        }
        let raw = fs::read_to_string(self.weights_dir_file()).ok()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some((PathBuf::from(trimmed), "config"))
        }
    }

    pub fn desired_file(&self) -> PathBuf {
        self.root.join("desired.json")
    }

    pub fn local_state_file(&self) -> PathBuf {
        self.root.join("local.toml")
    }

    pub fn local_state_adopted_file(&self) -> PathBuf {
        self.root.join("local.toml.adopted")
    }

    pub fn control_sock_file(&self) -> PathBuf {
        self.root.join("control.sock")
    }

    pub fn daemon_pid_file(&self) -> PathBuf {
        self.root.join("daemon.pid")
    }

    pub fn halted_file(&self) -> PathBuf {
        self.root.join("halted.json")
    }

    pub fn port_file(&self) -> PathBuf {
        self.root.join("port")
    }

    pub fn daemon_log_file(&self) -> PathBuf {
        self.root.join("daemon.log")
    }

    pub fn hf_dir(&self) -> PathBuf {
        self.root.join("hf")
    }

    pub fn recipes_dir(&self) -> PathBuf {
        self.configured_weights_dir()
            .map(|(p, _)| p)
            .unwrap_or_else(|| self.root.join("recipes"))
    }

    pub fn recipes_hf_dir(&self) -> PathBuf {
        self.recipes_dir().join("hf")
    }

    pub fn recipes_hf_headers_dir(&self) -> PathBuf {
        self.recipes_dir().join("hf-headers")
    }

    pub fn weights_dir(&self) -> PathBuf {
        self.root.join("weights")
    }

    pub fn recipes_cache_dir(&self) -> PathBuf {
        self.root.join("cache").join("recipes")
    }

    pub fn instances_dir(&self) -> PathBuf {
        self.root.join("instances")
    }

    pub fn instance_dir(&self, instance_id: &str) -> PathBuf {
        self.instances_dir().join(instance_id)
    }

    pub fn instance_recipe_file(&self, instance_id: &str) -> PathBuf {
        self.instance_dir(instance_id).join("recipe.toml")
    }

    pub fn instance_port_file(&self, instance_id: &str) -> PathBuf {
        self.instance_dir(instance_id).join("port")
    }

    pub fn instance_log_file(&self, instance_id: &str) -> PathBuf {
        self.instance_dir(instance_id).join("log")
    }

    pub fn current_dir(&self) -> PathBuf {
        self.root.join("current")
    }

    pub fn tesserax_bin(&self) -> PathBuf {
        self.current_dir().join(TESSERAX_BIN)
    }

    pub fn versions_dir(&self) -> PathBuf {
        self.root.join("versions")
    }

    pub fn install_origin_file(&self) -> PathBuf {
        self.root.join("install-origin.json")
    }

    pub fn components_dir(&self) -> PathBuf {
        self.root.join("components")
    }

    pub fn component_dir(&self, name: &str) -> PathBuf {
        self.components_dir().join(name)
    }

    pub fn component_lock_file(&self, name: &str) -> PathBuf {
        self.component_dir(name).join(".lock")
    }

    pub fn component_current_link(&self, name: &str) -> PathBuf {
        self.component_dir(name).join("current")
    }

    pub fn component_version_dir(&self, name: &str, version: &str) -> PathBuf {
        self.component_dir(name).join(version)
    }

    pub fn donate_dir(&self) -> PathBuf {
        self.root.join("donate")
    }

    pub fn loader_dir(&self) -> PathBuf {
        self.root.join("loader")
    }

    /// Scratch recipes used to fetch pinned downloads. Weights live in `recipes_hf_dir`.
    pub fn downloads_dir(&self) -> PathBuf {
        self.root.join("downloads")
    }

    pub fn tune_dir(&self) -> PathBuf {
        self.root.join("tune")
    }

    pub fn tune_run_dir(&self, run_id: &str) -> PathBuf {
        self.tune_dir().join(run_id)
    }

    pub fn tune_recipe_file(&self, run_id: &str) -> PathBuf {
        self.tune_run_dir(run_id).join("recipe.toml")
    }

    pub fn tune_overlay_file(&self, run_id: &str) -> PathBuf {
        self.tune_run_dir(run_id).join("overlay.toml")
    }

    pub fn tune_journal_file(&self, run_id: &str) -> PathBuf {
        self.tune_run_dir(run_id).join("journal.jsonl")
    }

    pub fn tune_log_file(&self, run_id: &str) -> PathBuf {
        self.tune_run_dir(run_id).join("tune.log")
    }

    pub fn loader_pid_file(&self) -> PathBuf {
        self.loader_dir().join("loader.pid")
    }

    pub fn loader_local_token_file(&self) -> PathBuf {
        self.loader_dir().join("local-token")
    }

    pub fn loader_config_file(&self) -> PathBuf {
        self.loader_dir().join("loader.toml")
    }

    pub fn mentat_dir(&self) -> PathBuf {
        self.root.join("mentat")
    }

    pub fn mentat_secret_file(&self) -> PathBuf {
        self.mentat_dir().join("secret")
    }

    pub fn mentat_mesh_config_file(&self) -> PathBuf {
        self.mentat_dir().join("mesh.toml")
    }

    pub fn mentat_head_json_file(&self) -> PathBuf {
        self.mentat_dir().join("head.json")
    }

    pub fn mentat_pid_file(&self) -> PathBuf {
        self.mentat_dir().join("mentatd.pid")
    }

    pub fn mentat_router_pid_file(&self) -> PathBuf {
        self.mentat_dir().join("router.pid")
    }

    pub fn ensure_layout(&self) -> Result<()> {
        fs::create_dir_all(&self.root)
            .with_context(|| format!("failed to create state dir {}", self.root.display()))?;
        fs::create_dir_all(self.instances_dir())?;
        fs::create_dir_all(self.hf_dir())?;
        fs::create_dir_all(self.recipes_dir())?;
        Ok(())
    }
}

#[cfg(windows)]
pub fn detect_install_mode() -> InstallMode {
    let in_system_dir = || -> Option<bool> {
        let exe = fs::canonicalize(std::env::current_exe().ok()?).ok()?;
        let system = fs::canonicalize(default_state_dir(InstallMode::System).ok()?).ok()?;
        Some(exe.starts_with(system))
    };
    if in_system_dir() == Some(true) {
        InstallMode::System
    } else {
        InstallMode::User
    }
}

#[cfg(unix)]
pub fn detect_install_mode() -> InstallMode {
    let euid = nix::unistd::geteuid();
    if let Ok(Some(user)) = nix::unistd::User::from_uid(euid) {
        #[cfg(target_os = "linux")]
        if user.name == "kindling" {
            return InstallMode::System;
        }
        #[cfg(target_os = "macos")]
        if user.name == "_kindling" {
            return InstallMode::System;
        }
    }
    InstallMode::User
}

pub fn system_user_name() -> &'static str {
    #[cfg(target_os = "macos")]
    {
        "_kindling"
    }
    #[cfg(not(target_os = "macos"))]
    {
        "kindling"
    }
}

pub fn default_state_dir(mode: InstallMode) -> Result<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        match mode {
            InstallMode::System => Ok(PathBuf::from("/Library/Application Support/Kindling")),
            InstallMode::User => {
                let home = std::env::var_os("HOME")
                    .context("HOME is not set; pass --state-dir explicitly")?;
                Ok(PathBuf::from(home).join("Library/Application Support/Kindling"))
            }
        }
    }
    #[cfg(windows)]
    {
        let var = match mode {
            InstallMode::System => "ProgramData",
            InstallMode::User => "LOCALAPPDATA",
        };
        let base = std::env::var_os(var)
            .with_context(|| format!("{var} is not set; pass --state-dir explicitly"))?;
        Ok(PathBuf::from(base).join("Kindling"))
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        match mode {
            InstallMode::System => Ok(PathBuf::from("/var/lib/kindling")),
            InstallMode::User => {
                if let Some(xdg) = std::env::var_os("XDG_DATA_HOME")
                    && !xdg.is_empty()
                {
                    return Ok(PathBuf::from(xdg).join("kindling"));
                }
                let home = std::env::var_os("HOME")
                    .context("HOME is not set; pass --state-dir explicitly")?;
                Ok(PathBuf::from(home).join(".local/share/kindling"))
            }
        }
    }
}

pub const KINDLING_BIN: &str = if cfg!(windows) {
    "kindling.exe"
} else {
    "kindling"
};
pub const TESSERAX_BIN: &str = if cfg!(windows) {
    "tesserax.exe"
} else {
    "tesserax"
};

/// `stem` with the platform executable suffix (`.exe` on Windows).
pub fn bin_name(stem: &str) -> String {
    format!("{stem}{}", std::env::consts::EXE_SUFFIX)
}

/// Sets Unix permission bits; Windows has no equivalent, so it is a no-op.
pub fn set_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode))
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mode);
        Ok(())
    }
}

/// Sets the creation mode on `opts` on Unix; no-op on Windows.
pub fn create_mode(opts: &mut OpenOptions, mode: u32) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode);
    }
    #[cfg(not(unix))]
    {
        let _ = (opts, mode);
    }
}

/// True for a regular file that can be run: any execute bit on Unix, any file on Windows.
pub fn is_executable(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        path.is_file()
    }
}

/// Atomically points directory link `link` at `target` (relative to `link`'s parent):
/// a symlink swapped by rename on Unix, a junction swapped via a sibling `.old` on Windows.
pub fn swap_dir_link(link: &Path, target: &Path) -> std::io::Result<()> {
    let parent = link.parent().unwrap_or_else(|| Path::new("."));
    let name = link
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid link"))?;
    let pid = std::process::id();
    let tmp = parent.join(format!(".{name}.{pid}.tmp"));
    #[cfg(unix)]
    {
        let _ = fs::remove_file(&tmp);
        std::os::unix::fs::symlink(target, &tmp)?;
        if let Err(err) = fs::rename(&tmp, link) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        let old = parent.join(format!(".{name}.{pid}.old"));
        let _ = fs::remove_dir(&tmp);
        junction::create(parent.join(target), &tmp)?;
        let had = fs::rename(link, &old).is_ok();
        if let Err(err) = fs::rename(&tmp, link) {
            if had {
                let _ = fs::rename(&old, link);
            }
            let _ = fs::remove_dir(&tmp);
            return Err(err);
        }
        // Removes only the junction, never its target directory.
        let _ = fs::remove_dir(&old);
        Ok(())
    }
}

/// Atomically writes `data` to `path` via a sibling `.part` file and rename.
pub fn write_atomic(path: &Path, data: &[u8], secret: bool) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("invalid target path")?;
    let part_path =
        path.with_file_name(format!(".{file_name}.{:016x}.part", rand::random::<u64>()));

    let mode = if secret { 0o600 } else { 0o644 };
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    create_mode(&mut opts, mode);
    let mut file = opts
        .open(&part_path)
        .with_context(|| format!("failed to open {}", part_path.display()))?;
    file.write_all(data)
        .with_context(|| format!("failed to write {}", part_path.display()))?;
    file.sync_all()
        .with_context(|| format!("failed to sync {}", part_path.display()))?;
    #[cfg(unix)]
    if let Err(err) = hand_off_to_service_user(&file, path) {
        let _ = fs::remove_file(&part_path);
        return Err(err);
    }
    drop(file);

    fs::rename(&part_path, path).with_context(|| {
        format!(
            "failed to rename {} to {}",
            part_path.display(),
            path.display()
        )
    })?;
    Ok(())
}

fn has_user_cli_state(dir: &Path) -> bool {
    if dir.join("port").is_file()
        || dir.join("daemon.log").is_file()
        || dir.join("control.sock").exists()
        || dir.join("local.toml").is_file()
    {
        return true;
    }
    fs::read_dir(dir.join("instances"))
        .ok()
        .and_then(|mut it| it.next())
        .is_some()
}

fn has_system_cli_state(dir: &Path) -> bool {
    dir.join("port").is_file()
        || dir.join("daemon.log").is_file()
        || dir.join("control.sock").exists()
}

pub fn resolve_client_paths(
    override_dir: Option<PathBuf>,
    user_dir: PathBuf,
    system_dir: PathBuf,
    detected_mode: InstallMode,
) -> Paths {
    if let Some(dir) = override_dir {
        return Paths::with_root(dir, detected_mode);
    }
    if detected_mode == InstallMode::System {
        return Paths::with_root(system_dir, InstallMode::System);
    }
    if has_user_cli_state(&user_dir) {
        return Paths::with_root(user_dir, InstallMode::User);
    }
    if has_system_cli_state(&system_dir) {
        return Paths::with_root(system_dir, InstallMode::System);
    }
    Paths::with_root(user_dir, InstallMode::User)
}

fn local_run_paths(paths: Paths, detected_mode: InstallMode, user_dir: PathBuf) -> Paths {
    if paths.install_mode != InstallMode::System
        || detected_mode == InstallMode::System
        || dir_writable(&paths.recipes_dir())
    {
        return paths;
    }
    Paths::with_root(user_dir, InstallMode::User)
}

fn dir_writable(dir: &Path) -> bool {
    if fs::create_dir_all(dir).is_err() {
        return false;
    }
    let probe = dir.join(format!(".kindling-write-probe-{}", std::process::id()));
    let ok = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .is_ok();
    let _ = fs::remove_file(&probe);
    ok
}

/// True when a root process writes into a directory owned by someone else (a system state dir
/// owned by the service user), where the files it creates must be handed to that owner.
pub fn root_in_foreign_dir(euid: u32, dir_uid: u32) -> bool {
    euid == 0 && dir_uid != 0
}

/// Owner `(uid, gid)` for files that `euid` writes into a directory owned by `dir_uid`:
/// the service user when root writes into that user's state dir, otherwise no change.
#[cfg(unix)]
fn handoff_owner(euid: u32, dir_uid: u32, svc: Option<(u32, u32)>) -> Option<(u32, u32)> {
    svc.filter(|(uid, _)| root_in_foreign_dir(euid, dir_uid) && *uid == dir_uid)
}

/// Chowns `part` to the service user when root is writing into the service user's directory,
/// so the unprivileged daemon can still read the file after the rename.
#[cfg(unix)]
fn hand_off_to_service_user(part: &fs::File, dest: &Path) -> Result<()> {
    use nix::unistd::{Gid, Uid, User, fchown, geteuid};
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;

    let euid = geteuid();
    if !euid.is_root() {
        return Ok(());
    }
    let parent = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let meta = fs::metadata(parent)?;
    if meta.uid() == 0 {
        return Ok(());
    }
    let svc = User::from_name(system_user_name())?.map(|u| (u.uid.as_raw(), u.gid.as_raw()));
    if let Some((uid, gid)) = handoff_owner(euid.as_raw(), meta.uid(), svc) {
        fchown(
            part.as_raw_fd(),
            Some(Uid::from_raw(uid)),
            Some(Gid::from_raw(gid)),
        )
        .with_context(|| {
            format!(
                "failed to hand {} to {}",
                dest.display(),
                system_user_name()
            )
        })?;
    }
    Ok(())
}

/// Why the machine token cannot be used by the daemon even though the file exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenProblem {
    /// Owned by a different user than the one the daemon runs as.
    WrongOwner { owner_uid: u32, expected_uid: u32 },
    /// Owned by the expected user but not readable by it (bad mode).
    Unreadable,
}

/// Checks `<state>/token` for the failure that makes the daemon fall back to standalone mode.
/// A token owned by the service user is healthy even when this process cannot read it.
#[cfg(unix)]
pub fn token_problem(paths: &Paths) -> Option<TokenProblem> {
    use nix::unistd::{User, geteuid};
    let euid = geteuid().as_raw();
    let expected = match paths.install_mode() {
        InstallMode::System => User::from_name(system_user_name())
            .ok()
            .flatten()?
            .uid
            .as_raw(),
        InstallMode::User => euid,
    };
    token_problem_at(&paths.token_file(), euid, expected)
}

#[cfg(not(unix))]
pub fn token_problem(_paths: &Paths) -> Option<TokenProblem> {
    None
}

#[cfg(unix)]
fn token_problem_at(path: &Path, euid: u32, expected_uid: u32) -> Option<TokenProblem> {
    use std::os::unix::fs::MetadataExt;
    let metadata = fs::metadata(path).ok()?;
    let owner_uid = metadata.uid();
    if owner_uid != expected_uid {
        return Some(TokenProblem::WrongOwner {
            owner_uid,
            expected_uid,
        });
    }
    // Only the owner's own read says anything: other users are denied by design.
    if metadata.mode() & 0o400 == 0
        || (euid == expected_uid
            && fs::File::open(path)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied))
    {
        return Some(TokenProblem::Unreadable);
    }
    None
}

pub fn read_trimmed_secret(path: &Path) -> Option<String> {
    let raw = fs::read_to_string(path).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_dir(name: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "kindling-paths-test-{name}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn swap_dir_link_repoints_and_keeps_old_target() {
        let base = temp_dir("swap");
        for v in ["1", "2"] {
            fs::create_dir_all(base.join("versions").join(v)).unwrap();
            fs::write(base.join("versions").join(v).join("id"), v).unwrap();
        }
        let link = base.join("current");
        swap_dir_link(&link, &Path::new("versions").join("1")).unwrap();
        assert_eq!(fs::read_to_string(link.join("id")).unwrap(), "1");
        swap_dir_link(&link, &Path::new("versions").join("2")).unwrap();
        assert_eq!(fs::read_to_string(link.join("id")).unwrap(), "2");
        assert!(fs::read_link(&link).unwrap().ends_with("2"));
        assert!(base.join("versions/1/id").is_file());
        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn local_run_uses_user_dir_when_system_recipe_cache_is_not_writable() {
        use std::os::unix::fs::PermissionsExt;
        let base = temp_dir("local-run");
        let user_dir = base.join("user");
        let system_dir = base.join("system");
        fs::create_dir_all(system_dir.join("recipes")).unwrap();
        fs::set_permissions(
            system_dir.join("recipes"),
            fs::Permissions::from_mode(0o555),
        )
        .unwrap();
        let read_only = !dir_writable(&system_dir.join("recipes"));

        let fallback = Paths::with_root(system_dir.clone(), InstallMode::System);
        let resolved = local_run_paths(fallback, InstallMode::User, user_dir.clone());
        // Root ignores mode bits; the fallback only applies when the cache really is read-only.
        if read_only {
            assert_eq!(resolved.root(), user_dir.as_path());
            assert_eq!(resolved.install_mode(), InstallMode::User);
        }

        // The service user itself and explicit user paths keep their dirs.
        let service = Paths::with_root(system_dir.clone(), InstallMode::System);
        assert_eq!(
            local_run_paths(service, InstallMode::System, user_dir.clone()).root(),
            system_dir.as_path()
        );
        let explicit = Paths::with_root(system_dir.clone(), InstallMode::User);
        assert_eq!(
            local_run_paths(explicit, InstallMode::User, user_dir.clone()).root(),
            system_dir.as_path()
        );

        fs::set_permissions(
            system_dir.join("recipes"),
            fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        let shared = Paths::with_root(system_dir.clone(), InstallMode::System);
        assert_eq!(
            local_run_paths(shared, InstallMode::User, user_dir).root(),
            system_dir.as_path()
        );
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn client_paths_falls_back_to_system_when_user_port_missing() {
        let base = temp_dir("fallback");
        let user_dir = base.join("user");
        let system_dir = base.join("system");
        fs::create_dir_all(&user_dir).unwrap();
        fs::create_dir_all(&system_dir).unwrap();
        fs::write(system_dir.join("port"), "8080\n").unwrap();

        let resolved = resolve_client_paths(
            None,
            user_dir.clone(),
            system_dir.clone(),
            InstallMode::User,
        );
        assert_eq!(resolved.root(), system_dir.as_path());
        assert_eq!(resolved.install_mode(), InstallMode::System);

        // Once user port file exists, user state dir takes precedence.
        fs::write(user_dir.join("port"), "8081\n").unwrap();
        let resolved_user = resolve_client_paths(
            None,
            user_dir.clone(),
            system_dir.clone(),
            InstallMode::User,
        );
        assert_eq!(resolved_user.root(), user_dir.as_path());
        assert_eq!(resolved_user.install_mode(), InstallMode::User);

        // Explicit --state-dir always overrides both user and system dirs.
        let custom_dir = base.join("custom");
        let resolved_override = resolve_client_paths(
            Some(custom_dir.clone()),
            user_dir,
            system_dir,
            InstallMode::User,
        );
        assert_eq!(resolved_override.root(), custom_dir.as_path());
        assert_eq!(resolved_override.install_mode(), InstallMode::User);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn client_paths_falls_back_on_system_daemon_log_when_port_absent() {
        let base = temp_dir("daemon-log-fallback");
        let user_dir = base.join("user");
        let system_dir = base.join("system");
        fs::create_dir_all(&user_dir).unwrap();
        fs::create_dir_all(&system_dir).unwrap();
        fs::write(system_dir.join("daemon.log"), "started\n").unwrap();

        let resolved = resolve_client_paths(None, user_dir, system_dir.clone(), InstallMode::User);
        assert_eq!(resolved.root(), system_dir.as_path());
        assert_eq!(resolved.install_mode(), InstallMode::System);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn client_paths_stays_user_when_neither_port_exists() {
        let base = temp_dir("neither");
        let user_dir = base.join("user");
        let system_dir = base.join("system");
        fs::create_dir_all(&user_dir).unwrap();
        fs::create_dir_all(&system_dir).unwrap();

        let resolved = resolve_client_paths(None, user_dir.clone(), system_dir, InstallMode::User);
        assert_eq!(resolved.root(), user_dir.as_path());
        assert_eq!(resolved.install_mode(), InstallMode::User);

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn root_hands_files_only_to_the_service_user_owning_the_dir() {
        let svc = Some((300, 301));
        assert_eq!(handoff_owner(0, 300, svc), Some((300, 301)));
        // Not root, root-owned dir (user-mode root install), or a dir owned by someone else.
        assert_eq!(handoff_owner(1000, 300, svc), None);
        assert_eq!(handoff_owner(0, 0, svc), None);
        assert_eq!(handoff_owner(0, 1000, svc), None);
        assert_eq!(handoff_owner(0, 300, None), None);
    }

    #[cfg(unix)]
    #[test]
    fn write_atomic_keeps_caller_ownership_outside_root() {
        use std::os::unix::fs::MetadataExt;
        let dir = temp_dir("owner");
        let target = dir.join("token");
        write_atomic(&target, b"secret\n", true).unwrap();
        let meta = fs::metadata(&target).unwrap();
        assert_eq!(meta.uid(), nix::unistd::geteuid().as_raw());
        assert_eq!(meta.mode() & 0o777, 0o600);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn token_problem_flags_wrong_owner_and_unreadable_but_not_other_users() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("token-problem");
        let token = dir.join("token");
        let me = nix::unistd::geteuid().as_raw();
        assert_eq!(token_problem_at(&token, me, me), None, "missing token");

        fs::write(&token, "kdm_token\n").unwrap();
        fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(token_problem_at(&token, me, me), None);
        assert_eq!(
            token_problem_at(&token, me, me + 1),
            Some(TokenProblem::WrongOwner {
                owner_uid: me,
                expected_uid: me + 1
            })
        );
        // The service user owns it; an unprivileged caller is denied by mode, which is healthy.
        assert_eq!(token_problem_at(&token, me + 1, me), None);

        fs::set_permissions(&token, fs::Permissions::from_mode(0o000)).unwrap();
        if fs::File::open(&token).is_err() {
            // Root bypasses mode bits, so this half only runs for unprivileged test users.
            assert_eq!(
                token_problem_at(&token, me, me),
                Some(TokenProblem::Unreadable)
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }
}

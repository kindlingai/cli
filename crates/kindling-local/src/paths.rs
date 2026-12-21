use anyhow::{Context, Result};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

const WEIGHTS_DIR_ENV: &str = "KINDLING_WEIGHTS_DIR";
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

    /// `status`/`whoami`/`logs`: explicit, else live user, else system.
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

    /// Keeps state dir while writable, else uses user cache.
    pub fn for_local_run(self) -> Result<Self> {
        let user_dir = default_state_dir(InstallMode::User).ok();
        local_run_paths(self, detect_install_mode(), user_dir)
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

    /// `env` (`KINDLING_WEIGHTS_DIR`) or `config` (`<state>/weights_dir`).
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

    /// Prefer the state directory's writable recipe cache, then the user's.
    pub fn client_recipes_dir(&self) -> PathBuf {
        let dir = self.recipes_dir();
        if dir_writable(&dir) {
            return dir;
        }
        default_state_dir(InstallMode::User).map_or(dir, |user| user.join("recipes"))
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

    /// True if the caller can write into `components_dir()`.
    pub fn components_writable(&self) -> bool {
        let target = self.components_dir();
        let mut cur = target.as_path();
        while !cur.exists() {
            match cur.parent() {
                Some(p) if !p.as_os_str().is_empty() && p != cur => cur = p,
                _ => return false,
            }
        }
        probe_writable(cur)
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

    /// Scratch recipes for pinned downloads. Weights use `recipes_hf_dir`.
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

/// Sets Unix permission bits. No-op on Windows.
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

/// Sets `opts` creation mode. No-op on Windows.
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

/// Regular file with an execute bit (any file on Windows).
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

/// `target` is parent-relative. Symlink rename. Windows junction via `.old`.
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
        if let Err(err) = hand_symlink_service(&tmp, parent) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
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

/// Atomically writes `path` via a sibling `.part` and rename.
pub fn write_atomic(path: &Path, data: &[u8], secret: bool) -> Result<()> {
    if let Some(parent) = path.parent() {
        ensure_service_dir(parent)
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
    if let Err(err) = hand_to_service(&file, path) {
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

fn resolve_client_paths(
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

fn dir_owned_private(path: &Path) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.uid() == nix::unistd::geteuid().as_raw() && (meta.mode() & 0o777) == 0o700
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn create_private_dir(dir: &Path) -> bool {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir).is_ok() && dir_owned_private(dir)
}

fn fallback_run_in(base: &Path) -> Result<PathBuf> {
    #[cfg(unix)]
    let prefix = format!("kindling-local-{}", nix::unistd::geteuid().as_raw());
    #[cfg(not(unix))]
    let prefix = "kindling-local".to_string();
    let preferred = base.join(&prefix);
    if dir_owned_private(&preferred) || create_private_dir(&preferred) {
        return Ok(preferred);
    }
    for attempt in 0..16u32 {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let unique = base.join(format!(
            "{prefix}-{}-{nanos:x}-{attempt}",
            std::process::id()
        ));
        if create_private_dir(&unique) {
            return Ok(unique);
        }
    }
    anyhow::bail!(
        "failed to create private fallback run dir in {}",
        base.display()
    )
}

fn fallback_run_dir() -> Result<PathBuf> {
    fallback_run_in(&std::env::temp_dir())
}

fn path_run_writable(paths: &Paths) -> bool {
    dir_writable(paths.root())
        && dir_writable(&paths.recipes_dir())
        && (!paths.hf_dir().exists() || dir_writable(&paths.hf_dir()))
}

fn local_run_paths(
    paths: Paths,
    detected_mode: InstallMode,
    user_dir: Option<PathBuf>,
) -> Result<Paths> {
    if path_run_writable(&paths)
        || (paths.install_mode == InstallMode::System && detected_mode == InstallMode::System)
    {
        return Ok(paths);
    }
    if let Some(dir) = user_dir {
        let user_paths = Paths::with_root(dir, InstallMode::User);
        if user_paths.root() != paths.root() && path_run_writable(&user_paths) {
            return Ok(user_paths);
        }
    }
    Ok(Paths::with_root(fallback_run_dir()?, InstallMode::User))
}

fn probe_writable(dir: &Path) -> bool {
    let probe = dir.join(format!(
        ".kindling-write-probe-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let ok = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .is_ok();
    let _ = fs::remove_file(&probe);
    ok
}

fn dir_writable(dir: &Path) -> bool {
    fs::create_dir_all(dir).is_ok() && probe_writable(dir)
}

/// True when root writes into another user's (service) dir.
#[cfg(unix)]
pub fn root_in_foreign_dir(euid: u32, dir_uid: u32) -> bool {
    euid == 0 && dir_uid != 0
}

/// New file `(uid, gid)`: dir owner's when root writes.
#[cfg(unix)]
fn handoff_owner(euid: u32, dir_uid: u32, svc: Option<(u32, u32)>) -> Option<(u32, u32)> {
    svc.filter(|(uid, _)| root_in_foreign_dir(euid, dir_uid) && *uid == dir_uid)
}

/// Target `(uid, gid)` when root writes inside a service dir.
#[cfg(unix)]
fn service_owner_for(dir: &Path) -> Result<Option<(u32, u32)>> {
    use nix::unistd::{User, geteuid};
    use std::os::unix::fs::MetadataExt;

    let euid = geteuid();
    if !euid.is_root() {
        return Ok(None);
    }
    let meta = fs::metadata(dir)?;
    if meta.uid() == 0 {
        return Ok(None);
    }
    let svc = User::from_name(system_user_name())?.map(|u| (u.uid.as_raw(), u.gid.as_raw()));
    Ok(handoff_owner(euid.as_raw(), meta.uid(), svc))
}

#[cfg(unix)]
fn hand_symlink_service(link: &Path, parent: &Path) -> std::io::Result<()> {
    use nix::fcntl::AtFlags;
    use nix::unistd::{Gid, Uid, fchownat};

    let Ok(Some((uid, gid))) = service_owner_for(parent) else {
        return Ok(());
    };
    fchownat(
        None,
        link,
        Some(Uid::from_raw(uid)),
        Some(Gid::from_raw(gid)),
        AtFlags::AT_SYMLINK_NOFOLLOW,
    )
    .map_err(|e| std::io::Error::from_raw_os_error(e as i32))
}

#[cfg(unix)]
fn missing_dir_chain(dir: &Path) -> (Option<PathBuf>, Vec<PathBuf>) {
    let mut missing = Vec::new();
    let mut cur = dir;
    while !cur.as_os_str().is_empty() && !cur.exists() {
        missing.push(cur.to_path_buf());
        match cur.parent() {
            Some(parent) if parent != cur => cur = parent,
            _ => {
                missing.reverse();
                return (None, missing);
            }
        }
    }
    missing.reverse();
    let anchor = if cur.as_os_str().is_empty() {
        Some(PathBuf::from("."))
    } else {
        Some(cur.to_path_buf())
    };
    (anchor, missing)
}

/// Creates `dir` and hands new dirs to the service user.
pub fn ensure_service_dir(dir: &Path) -> Result<()> {
    if dir.as_os_str().is_empty() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use nix::unistd::{Gid, Uid, chown, geteuid};
        let handoff = if geteuid().is_root() {
            let (anchor, missing) = missing_dir_chain(dir);
            let owner = anchor
                .as_deref()
                .and_then(|a| service_owner_for(a).ok().flatten());
            owner.map(|o| (o, missing))
        } else {
            None
        };
        fs::create_dir_all(dir)?;
        if let Some(((uid, gid), missing)) = handoff {
            for created in missing {
                chown(&created, Some(Uid::from_raw(uid)), Some(Gid::from_raw(gid))).with_context(
                    || {
                        format!(
                            "failed to hand {} to {}",
                            created.display(),
                            system_user_name()
                        )
                    },
                )?;
            }
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(dir)?;
        Ok(())
    }
}

/// Chowns `part` so the service daemon can read.
#[cfg(unix)]
pub fn hand_to_service(part: &fs::File, dest: &Path) -> Result<()> {
    use nix::unistd::{Gid, Uid, fchown};
    use std::os::fd::AsRawFd;

    let parent = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    if let Some((uid, gid)) = service_owner_for(parent)? {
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

/// No-op on non-Unix platforms.
#[cfg(not(unix))]
pub fn hand_to_service(_part: &fs::File, _dest: &Path) -> Result<()> {
    Ok(())
}

/// True when any error in `err`'s chain is `PermissionDenied`.
pub fn is_permission_denied(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io_err| io_err.kind() == std::io::ErrorKind::PermissionDenied)
    })
}

/// Why the daemon can't use an existing machine token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(unix), allow(dead_code))]
pub enum TokenProblem {
    /// Owned by someone other than the daemon's user.
    WrongOwner { owner_uid: u32, expected_uid: u32 },
    /// Right owner, but mode denies reading.
    Unreadable,
}

/// Finds token faults forcing standalone. Unreadable-by-others is healthy.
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
    // Only the owner's read bit matters. Others are denied.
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
mod paths_test;

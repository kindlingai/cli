use crate::paths::Paths;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

pub const INSTALL_ORIGIN_ENV: &str = "KINDLING_INSTALL_ORIGIN";
pub const HOMEBREW_UPGRADE_CMD: &str = "brew upgrade kindlingai/tap/kindling";
pub const NPM_UPGRADE_CMD: &str = "npm install -g @kindlingai/cli@latest";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstallOrigin {
    SelfManaged,
    Homebrew,
    Npm,
    External,
}

impl InstallOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SelfManaged => "self_managed",
            Self::Homebrew => "homebrew",
            Self::Npm => "npm",
            Self::External => "external",
        }
    }

    pub fn parse_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "self" | "self_managed" | "self-managed" => Some(Self::SelfManaged),
            "homebrew" | "brew" => Some(Self::Homebrew),
            "npm" => Some(Self::Npm),
            "external" => Some(Self::External),
            _ => None,
        }
    }

    pub fn is_self_managed(self) -> bool {
        matches!(self, Self::SelfManaged)
    }

    pub fn upgrade_command(self) -> Option<&'static str> {
        match self {
            Self::Homebrew => Some(HOMEBREW_UPGRADE_CMD),
            Self::Npm => Some(NPM_UPGRADE_CMD),
            Self::SelfManaged | Self::External => None,
        }
    }
}

impl fmt::Display for InstallOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InstallOriginMetadata {
    pub origin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

pub fn read_install_origin_metadata(paths: &Paths) -> Option<InstallOriginMetadata> {
    let raw = fs::read_to_string(paths.install_origin_file()).ok()?;
    serde_json::from_str::<InstallOriginMetadata>(&raw).ok()
}

pub fn detect_install_origin(paths: &Paths) -> InstallOrigin {
    let exe = std::env::current_exe().ok();
    let env_origin = std::env::var(INSTALL_ORIGIN_ENV).ok();
    detect_install_origin_with(exe.as_deref(), paths, env_origin.as_deref())
}

pub fn detect_install_origin_with(
    exe_path: Option<&Path>,
    paths: &Paths,
    env_origin: Option<&str>,
) -> InstallOrigin {
    // LOCAL SERVICE owns runtime state, not the executables on the machine PATH.
    if cfg!(windows) && paths.install_mode() == crate::paths::InstallMode::System {
        return InstallOrigin::External;
    }

    if let Some(raw) = env_origin
        && let Some(parsed) = InstallOrigin::parse_str(raw)
    {
        return parsed;
    }

    if let Some(exe) = exe_path {
        let resolved = canonical_or_raw(exe);
        if is_homebrew_path(&resolved) {
            return InstallOrigin::Homebrew;
        }
        if is_npm_path(&resolved) {
            return InstallOrigin::Npm;
        }
        if is_under_self_managed_dirs(&resolved, paths) {
            return InstallOrigin::SelfManaged;
        }
    }

    if let Some(meta) = read_install_origin_metadata(paths)
        && let Some(parsed) = InstallOrigin::parse_str(&meta.origin)
    {
        return parsed;
    }

    InstallOrigin::External
}

fn canonical_or_raw(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn is_homebrew_path(path: &Path) -> bool {
    let s = path.to_string_lossy();
    path.starts_with("/opt/homebrew")
        || path.starts_with("/usr/local/Cellar")
        || path.starts_with("/home/linuxbrew")
        || s.contains("/Cellar/kindling/")
        || s.contains("/homebrew/")
        || s.contains("/linuxbrew/")
}

fn is_npm_path(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.contains("node_modules/@kindlingai/cli")
}

fn is_under_self_managed_dirs(exe: &Path, paths: &Paths) -> bool {
    let versions_raw = paths.versions_dir();
    let versions_canon = canonical_or_raw(&versions_raw);
    let current_raw = paths.current_dir();
    let current_canon = canonical_or_raw(&current_raw);

    exe.starts_with(&versions_canon)
        || exe.starts_with(&versions_raw)
        || exe.starts_with(&current_canon)
        || exe.starts_with(&current_raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::InstallMode;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_paths(label: &str) -> (PathBuf, Paths) {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "kindling-origin-test-{label}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let paths = Paths::with_root(root.clone(), InstallMode::User);
        paths.ensure_layout().unwrap();
        (root, paths)
    }

    #[test]
    fn detects_homebrew_paths_and_upgrade_command() {
        let (root, paths) = temp_paths("brew");
        for path in [
            "/opt/homebrew/Cellar/kindling/0.3.0/bin/kindling",
            "/usr/local/Cellar/kindling/0.3.0/bin/kindling",
            "/home/linuxbrew/.linuxbrew/Cellar/kindling/0.3.0/bin/kindling",
        ] {
            let origin = detect_install_origin_with(Some(Path::new(path)), &paths, None);
            assert_eq!(origin, InstallOrigin::Homebrew, "failed for {path}");
            assert_eq!(origin.upgrade_command(), Some(HOMEBREW_UPGRADE_CMD));
            assert!(!origin.is_self_managed());
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn detects_npm_paths_and_env() {
        let (root, paths) = temp_paths("npm");
        let npm_exe =
            Path::new("/usr/local/lib/node_modules/@kindlingai/cli-darwin-arm64/bin/kindling");
        let origin = detect_install_origin_with(Some(npm_exe), &paths, None);
        assert_eq!(origin, InstallOrigin::Npm);
        assert_eq!(origin.upgrade_command(), Some(NPM_UPGRADE_CMD));

        let env_origin = detect_install_origin_with(
            Some(Path::new("/usr/local/bin/kindling")),
            &paths,
            Some("npm"),
        );
        assert_eq!(env_origin, InstallOrigin::Npm);
        let _ = fs::remove_dir_all(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_service_cannot_opt_into_replacing_the_machine_cli() {
        let (root, user) = temp_paths("service");
        let exe = user.versions_dir().join("1.0.0").join("kindling.exe");
        let service = Paths::with_root(root.clone(), InstallMode::System);
        assert_eq!(
            detect_install_origin_with(Some(&exe), &service, Some("self_managed")),
            InstallOrigin::External
        );
        assert_eq!(
            detect_install_origin_with(Some(&exe), &user, None),
            InstallOrigin::SelfManaged
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn detects_self_managed_under_versions_dir_and_metadata_fallback() {
        let (root, paths) = temp_paths("self");
        let ver_dir = paths.versions_dir().join("0.3.0");
        fs::create_dir_all(&ver_dir).unwrap();
        let exe = ver_dir.join("kindling");
        fs::write(&exe, b"bin").unwrap();

        let origin = detect_install_origin_with(Some(&exe), &paths, None);
        assert_eq!(origin, InstallOrigin::SelfManaged);
        assert_eq!(origin.as_str(), "self_managed");
        assert!(origin.is_self_managed());
        assert_eq!(origin.upgrade_command(), None);

        // External exe without metadata => External.
        let ext = detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
        assert_eq!(ext, InstallOrigin::External);

        // Metadata file overrides External fallback.
        fs::write(
            paths.install_origin_file(),
            r#"{"origin":"homebrew","channel":"stable"}"#,
        )
        .unwrap();
        let from_meta =
            detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
        assert_eq!(from_meta, InstallOrigin::Homebrew);

        fs::write(paths.install_origin_file(), r#"{"origin":"npm"}"#).unwrap();
        let from_npm_meta =
            detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
        assert_eq!(from_npm_meta, InstallOrigin::Npm);

        fs::write(paths.install_origin_file(), r#"{"origin":"self"}"#).unwrap();
        let from_self_meta =
            detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
        assert_eq!(from_self_meta, InstallOrigin::SelfManaged);

        let _ = fs::remove_dir_all(&root);
    }
}

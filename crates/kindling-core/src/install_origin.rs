use crate::paths::Paths;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

const INSTALL_ORIGIN_ENV: &str = "KINDLING_INSTALL_ORIGIN";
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
struct InstallOriginMetadata {
    pub origin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

fn read_install_origin_metadata(paths: &Paths) -> Option<InstallOriginMetadata> {
    let raw = fs::read_to_string(paths.install_origin_file()).ok()?;
    serde_json::from_str::<InstallOriginMetadata>(&raw).ok()
}

pub fn detect_install_origin(paths: &Paths) -> InstallOrigin {
    let exe = std::env::current_exe().ok();
    let env_origin = std::env::var(INSTALL_ORIGIN_ENV).ok();
    detect_install_origin_with(exe.as_deref(), paths, env_origin.as_deref())
}

fn detect_install_origin_with(
    exe_path: Option<&Path>,
    paths: &Paths,
    env_origin: Option<&str>,
) -> InstallOrigin {
    // LOCAL SERVICE owns runtime state, not PATH executables.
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
        if in_managed_dirs(&resolved, paths) {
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

fn in_managed_dirs(exe: &Path, paths: &Paths) -> bool {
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
mod install_origin_test;

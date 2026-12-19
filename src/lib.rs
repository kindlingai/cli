pub mod auth_cli;
pub mod bench_cli;
pub mod campfire_cli;
mod campfire_loader;
pub mod components;
pub mod control;
pub mod doctor;
pub mod donate;
pub mod downloads;
pub mod gpu;
pub mod guard;
pub mod hw_runner;
pub mod install_origin;
pub mod ipc;
pub mod lend;
mod lend_tunnel;
pub mod link;
pub mod loader;
pub mod local_state;
pub mod logs;
pub mod machine;
pub mod mentat;
pub mod metrics;
pub mod models_cli;
pub mod net;
pub mod osproc;
pub mod paths;
pub mod pause;
pub mod proto;
pub mod proxy;
pub mod recipe;
pub mod recipes_cli;
pub mod supervisor;
pub mod surface;
pub mod sync;
pub mod tune;
pub mod uninstall;
pub mod update;
pub mod ws;

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

pub const DAEMON_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const PROTOCOL_VERSION: &str = "1";
pub(crate) const DEFAULT_PORTAL_URL: &str = "https://app.kindlingai.dev";
const TESSERAX_BIN_ENV: &str = "KINDLING_TESSERAX_BIN";

pub fn tesserax_version() -> &'static str {
    include_str!("../TESSERAX_VERSION").trim()
}

/// Selected version dir first: `current` may lack a DLL.
pub fn resolve_installed_tesserax_version(
    paths: &paths::Paths,
    tesserax_bin: Option<&Path>,
) -> String {
    if let Some(bin) = tesserax_bin
        && let Some(parent) = bin.parent()
        && parent.parent()
            == Some(
                paths
                    .component_dir(components::COMPONENT_TESSERAX)
                    .as_path(),
            )
        && let Some(ver) = parent.file_name().and_then(|n| n.to_str())
        && ver != "current"
        && components::is_valid_component_version(ver)
    {
        return ver.to_string();
    }
    // Else the current component version, or compiled `TESSERAX_VERSION`.
    components::read_component_current_version(paths, components::COMPONENT_TESSERAX)
        .unwrap_or_else(|| tesserax_version().to_string())
}

pub fn portal_url() -> String {
    #[cfg(debug_assertions)]
    if let Ok(val) = std::env::var("KINDLING_PORTAL_URL")
        && !val.trim().is_empty()
    {
        return val.trim_end_matches('/').to_string();
    }
    DEFAULT_PORTAL_URL.to_string()
}

/// Finds `tesserax`: explicit/env, components, legacy sibling, then `PATH`.
pub fn resolve_tesserax_bin(paths: &paths::Paths) -> Option<PathBuf> {
    resolve_bin_with(paths, None)
}

pub fn resolve_bin_with(paths: &paths::Paths, explicit: Option<&Path>) -> Option<PathBuf> {
    let env_override = std::env::var(TESSERAX_BIN_ENV)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| {
            #[cfg(debug_assertions)]
            {
                std::env::var("KINDLING_TESSERAX")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            }
            #[cfg(not(debug_assertions))]
            {
                None
            }
        });
    let exe = std::env::current_exe().ok();
    let path_env = std::env::var_os("PATH");
    resolve_tesserax_bin_from(
        paths,
        explicit,
        env_override.as_deref(),
        exe.as_deref(),
        path_env.as_deref(),
    )
}

pub(crate) fn resolve_tesserax_bin_from(
    paths: &paths::Paths,
    explicit: Option<&Path>,
    env_override: Option<&str>,
    exe_path: Option<&Path>,
    path_env: Option<&OsStr>,
) -> Option<PathBuf> {
    // 1. Explicit flag or KINDLING_TESSERAX_BIN env var.
    if let Some(p) = explicit
        && !p.as_os_str().is_empty()
    {
        return Some(p.to_path_buf());
    }
    if let Some(val) = env_override.map(str::trim).filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(val));
    }

    // 2. Managed component: <state>/components/tesserax/current/tesserax or latest installed version.
    let current = paths.component_current_link(components::COMPONENT_TESSERAX);
    if let Some(bin) =
        components::find_cached_component_bin(&current, components::COMPONENT_TESSERAX)
    {
        return Some(bin);
    }
    if let Some(latest) =
        components::latest_installed_component_bin(paths, components::COMPONENT_TESSERAX)
    {
        return Some(latest);
    }

    // 3. Legacy sibling <exe_dir>/tesserax or legacy bundled <state>/current/tesserax.
    if let Some(exe) = exe_path
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join(paths::TESSERAX_BIN);
        if sibling.is_file() {
            return Some(sibling);
        }
    }
    let legacy_current = paths.tesserax_bin();
    if legacy_current.is_file() {
        return Some(legacy_current);
    }

    // 4. `tesserax` on PATH.
    if let Some(path_var) = path_env {
        for dir in std::env::split_paths(path_var) {
            let candidate = dir.join(paths::TESSERAX_BIN);
            if paths::is_executable(&candidate) {
                return Some(candidate);
            }
        }
    }

    None
}

#[cfg(test)]
mod lib_test;

pub mod auth_cli;
pub mod bench_cli;
pub mod campfire_cli;
mod campfire_loader;
pub mod components;
pub mod control;
pub mod doctor;
pub mod donate;
pub mod gpu;
pub mod guard;
pub mod hw_runner;
pub mod install_origin;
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
pub mod sync;
pub mod uninstall;
pub mod update;
pub mod ws;

use std::ffi::OsStr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

pub const DAEMON_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const PROTOCOL_VERSION: &str = "1";
pub const DEFAULT_PORTAL_URL: &str = "https://app.kindlingai.dev";
pub const TESSERAX_BIN_ENV: &str = "KINDLING_TESSERAX_BIN";

pub fn tesserax_version() -> &'static str {
    include_str!("../TESSERAX_VERSION").trim()
}

/// Resolves the installed `tesserax` component version from `<state>/components/tesserax/current`
/// (or a resolved component version directory under `<state>/components/tesserax/<ver>/`),
/// falling back to the compiled-in `TESSERAX_VERSION`.
pub fn resolve_installed_tesserax_version(
    paths: &paths::Paths,
    tesserax_bin: Option<&Path>,
) -> String {
    if let Some(ver) =
        components::read_component_current_version(paths, components::COMPONENT_TESSERAX)
    {
        return ver;
    }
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
    tesserax_version().to_string()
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

/// Resolves the `tesserax` binary in precedence order:
/// 1. Explicit `--tesserax` path or `KINDLING_TESSERAX_BIN` env var (plus `KINDLING_TESSERAX` in debug builds)
/// 2. `<state>/components/tesserax/current/tesserax` (or latest installed version in `<state>/components/tesserax/`)
/// 3. Legacy sibling `<exe_dir>/tesserax` (or legacy bundled `<state>/current/tesserax`)
/// 4. `tesserax` found on `PATH`
pub fn resolve_tesserax_bin(paths: &paths::Paths) -> Option<PathBuf> {
    resolve_tesserax_bin_with_override(paths, None)
}

pub fn resolve_tesserax_bin_with_override(
    paths: &paths::Paths,
    explicit: Option<&Path>,
) -> Option<PathBuf> {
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

pub fn resolve_tesserax_bin_from(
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
    let component_current = paths
        .component_current_link(components::COMPONENT_TESSERAX)
        .join("tesserax");
    if component_current.is_file() {
        return Some(component_current);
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
        let sibling = dir.join("tesserax");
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
            let candidate = dir.join("tesserax");
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }

    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    meta.is_file() && (meta.permissions().mode() & 0o111 != 0)
}

pub fn tesserax_binary(paths: &paths::Paths) -> PathBuf {
    resolve_tesserax_bin(paths).unwrap_or_else(|| paths.tesserax_bin())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::repoint_component_current;
    use crate::paths::{InstallMode, Paths};
    use std::ffi::OsString;
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "kindling-lib-test-{label}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_exec(path: &Path) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, b"#!/bin/sh\necho ok\n").unwrap();
        let mut perms = fs::metadata(path).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).unwrap();
    }

    #[test]
    fn resolve_tesserax_bin_follows_precedence_order() {
        let base = temp_dir("tesserax-prec");
        let state = base.join("state");
        let paths = Paths::with_root(state, InstallMode::User);
        paths.ensure_layout().unwrap();

        let path_dir = base.join("path-bin");
        let path_tesserax = path_dir.join("tesserax");
        write_exec(&path_tesserax);
        let path_env = OsString::from(path_dir.as_os_str());

        let exe_dir = base.join("exe-dir");
        let fake_exe = exe_dir.join("kindling");
        write_exec(&fake_exe);

        // 4. Only on PATH -> returns PATH binary.
        assert_eq!(
            resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
            Some(path_tesserax.clone())
        );

        // 3. Legacy sibling <exe_dir>/tesserax beats PATH.
        let sibling = exe_dir.join("tesserax");
        write_exec(&sibling);
        assert_eq!(
            resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
            Some(sibling.clone())
        );

        // 2b. Latest version under <state>/components/tesserax/ beats sibling.
        let v1_bin = paths
            .component_version_dir("tesserax", "0.6.11")
            .join("tesserax");
        let v2_bin = paths
            .component_version_dir("tesserax", "0.6.12")
            .join("tesserax");
        write_exec(&v1_bin);
        write_exec(&v2_bin);
        assert_eq!(
            resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
            Some(v2_bin.clone())
        );

        // 2a. <state>/components/tesserax/current/tesserax beats latest version scan.
        repoint_component_current(&paths, "tesserax", "0.6.11").unwrap();
        assert_eq!(
            resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
            Some(paths.component_current_link("tesserax").join("tesserax"))
        );

        // 1b. KINDLING_TESSERAX_BIN env var beats component cache.
        assert_eq!(
            resolve_tesserax_bin_from(
                &paths,
                None,
                Some("/custom/env/tesserax"),
                Some(&fake_exe),
                Some(&path_env),
            ),
            Some(PathBuf::from("/custom/env/tesserax"))
        );

        // 1a. Explicit --tesserax flag beats env var.
        assert_eq!(
            resolve_tesserax_bin_from(
                &paths,
                Some(Path::new("/custom/flag/tesserax")),
                Some("/custom/env/tesserax"),
                Some(&fake_exe),
                Some(&path_env),
            ),
            Some(PathBuf::from("/custom/flag/tesserax"))
        );

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn resolve_installed_tesserax_version_prefers_component_current_over_compiled() {
        let base = temp_dir("tesserax-ver");
        let state = base.join("state");
        let paths = Paths::with_root(state, InstallMode::User);
        paths.ensure_layout().unwrap();

        // With nothing installed, falls back to compiled-in TESSERAX_VERSION.
        assert_eq!(
            resolve_installed_tesserax_version(&paths, None),
            tesserax_version()
        );

        // Version directory without current symlink can be inferred from resolved binary path.
        let v_bin = paths
            .component_version_dir("tesserax", "0.7.0")
            .join("tesserax");
        write_exec(&v_bin);
        assert_eq!(
            resolve_installed_tesserax_version(&paths, Some(&v_bin)),
            "0.7.0"
        );
        // External binary path without current symlink falls back to compiled-in version.
        assert_eq!(
            resolve_installed_tesserax_version(&paths, Some(Path::new("/usr/local/bin/tesserax"))),
            tesserax_version()
        );

        // Once components/tesserax/current points to 0.7.1, it wins over compiled-in TESSERAX_VERSION.
        let v2_bin = paths
            .component_version_dir("tesserax", "0.7.1")
            .join("tesserax");
        write_exec(&v2_bin);
        repoint_component_current(&paths, "tesserax", "0.7.1").unwrap();
        assert_eq!(resolve_installed_tesserax_version(&paths, None), "0.7.1");
        assert_eq!(
            resolve_installed_tesserax_version(&paths, Some(&v_bin)),
            "0.7.1"
        );

        let _ = fs::remove_dir_all(&base);
    }
}

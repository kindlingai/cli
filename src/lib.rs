pub mod auth_cli;
pub mod bench_cli;
pub mod campfire_cli;
mod campfire_loader;
pub mod control;
pub mod doctor;
pub mod donate;
pub mod downloads;
pub mod guard;
pub mod hw_runner;
pub mod ipc;
pub mod lend;
pub mod lend_tunnel;
pub mod link;
pub mod logs;
pub mod models_cli;
pub mod proxy;
pub mod recipes_cli;
pub mod supervisor;
pub mod sync;
pub mod tune;
pub mod uninstall;
pub mod update;

use kindling_components::resolve_tesserax_bin_from;
use kindling_components::ws;
pub use kindling_components::{
    DAEMON_VERSION, PROTOCOL_VERSION, components, loader, mentat, net, osproc,
    resolve_installed_tesserax_version, tesserax_version,
};
use kindling_core::surface;
pub use kindling_core::{
    gpu, install_origin, local_state, machine, metrics, paths, pause, proto, recipe,
};

use std::path::{Path, PathBuf};

pub(crate) const DEFAULT_PORTAL_URL: &str = "https://app.kindlingai.dev";
const TESSERAX_BIN_ENV: &str = "KINDLING_TESSERAX_BIN";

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

pub mod auth_cli;
pub mod bench_cli;
pub mod campfire_cli;
pub mod control;
pub mod doctor;
pub mod hw_runner;
pub mod ipc;
pub mod logs;
pub mod models_cli;
pub mod recipes_cli;
pub mod uninstall;
pub mod update;

use kindling_components::resolve_tesserax_bin_from;
pub use kindling_components::{
    DAEMON_VERSION, PROTOCOL_VERSION, components, loader, mentat, net, osproc,
    resolve_installed_tesserax_version, tesserax_version,
};
use kindling_core::DEFAULT_PORTAL_URL;
pub use kindling_core::portal_url;
// The operator gateway reads the engine surface.
pub use kindling_core::{
    gpu, install_origin, local_state, machine, metrics, paths, pause, proto, recipe, surface,
};
pub use kindling_daemon::{link, proxy, sync};
use kindling_runtime::campfire_loader;
pub use kindling_runtime::{donate, guard, lend, lend_tunnel, supervisor};

use std::path::{Path, PathBuf};

const TESSERAX_BIN_ENV: &str = "KINDLING_TESSERAX_BIN";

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

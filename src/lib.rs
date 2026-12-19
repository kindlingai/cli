pub mod auth_cli;
pub mod campfire_cli;
pub mod hw_runner;

pub use kindling_commands::{
    bench_cli, control, doctor, logs, models_cli, recipes_cli, uninstall, update,
};
pub use kindling_components::{
    DAEMON_VERSION, PROTOCOL_VERSION, components, loader, mentat, net, osproc, resolve_bin_with,
    resolve_installed_tesserax_version, resolve_tesserax_bin, tesserax_version,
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

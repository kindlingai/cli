pub mod link;
pub mod proxy;
pub mod sync;

use kindling_components::{
    DAEMON_VERSION, PROTOCOL_VERSION, net, resolve_installed_tesserax_version, ws,
};
use kindling_core::{gpu, install_origin, local_state, machine, metrics, paths, proto, surface};
use kindling_runtime::{donate, supervisor, tune};

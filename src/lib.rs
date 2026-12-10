pub mod components;
pub mod donate;
pub mod gpu;
pub mod guard;
pub mod link;
pub mod loader;
pub mod logs;
pub mod machine;
pub mod metrics;
pub mod net;
pub mod paths;
pub mod proto;
pub mod proxy;
pub mod recipe;
pub mod supervisor;
pub mod sync;
pub mod uninstall;
pub mod update;
pub mod ws;

use std::path::PathBuf;

pub const DAEMON_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const PROTOCOL_VERSION: &str = "1";
pub const DEFAULT_PORTAL_URL: &str = "https://app.kindlingai.dev";

pub fn tesserax_version() -> &'static str {
    include_str!("../TESSERAX_VERSION").trim()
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

pub fn tesserax_binary(paths: &paths::Paths) -> PathBuf {
    #[cfg(debug_assertions)]
    if let Ok(val) = std::env::var("KINDLING_TESSERAX")
        && !val.trim().is_empty()
    {
        return PathBuf::from(val);
    }

    let current = paths.tesserax_bin();
    if current.exists() {
        return current;
    }

    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("tesserax");
        if sibling.exists() {
            return sibling;
        }
    }

    current
}

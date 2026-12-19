pub mod gpu;
pub mod install_origin;
pub mod local_state;
pub mod machine;
pub mod metrics;
pub mod paths;
pub mod pause;
pub mod proto;
pub mod recipe;
pub mod surface;

pub const DEFAULT_PORTAL_URL: &str = "https://app.kindlingai.dev";

pub fn portal_url() -> String {
    #[cfg(debug_assertions)]
    if let Ok(val) = std::env::var("KINDLING_PORTAL_URL")
        && !val.trim().is_empty()
    {
        return val.trim_end_matches('/').to_string();
    }
    DEFAULT_PORTAL_URL.to_string()
}

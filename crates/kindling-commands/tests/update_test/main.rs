#![cfg(unix)]
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::{SigningKey, VerifyingKey};
use kindling_commands::update::*;
use kindling_components::{
    components::{COMPONENT_TESSERAX, component_channel_fallback, read_component_current_version},
    resolve_installed_tesserax_version, tesserax_version,
};
use kindling_core::install_origin::{HOMEBREW_UPGRADE_CMD, InstallOrigin, NPM_UPGRADE_CMD};
use kindling_daemon::proxy::IdleTracker;
use kindling_testkit_commands::update::*;
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    time::{Duration, Instant},
};
use tokio::sync::watch;

mod updates_test;

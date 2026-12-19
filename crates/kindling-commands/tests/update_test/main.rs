#![cfg(unix)]

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{SigningKey, VerifyingKey};
use kindling_commands::update::{
    CliUpdateOutcome, LEGACY_ED25519_PUBKEY, ML_DSA_87_PUBKEY_LEN, RELEASE_MLDSA87_PUBKEYS_RAW,
    ReleaseKeyring, SignatureAlgorithm, apply_verified_update, derive_mldsa87_pubkey,
    release_keyring, resolve_channel, run_cli_update, semver_gt, sign_manifest_mldsa87,
    verify_manifest_signature, wait_until_idle, watch_with_origin,
};
use kindling_components::components::{
    COMPONENT_TESSERAX, ComponentChannelPointer, component_channel_fallback,
    read_component_current_version,
};
use kindling_components::{resolve_installed_tesserax_version, tesserax_version};
use kindling_core::install_origin::{HOMEBREW_UPGRADE_CMD, InstallOrigin, NPM_UPGRADE_CMD};
use kindling_core::metrics::MetricsStore;
use kindling_core::proto::UpdateSpec;
use kindling_daemon::proxy::IdleTracker;
use kindling_runtime::supervisor::Supervisor;
use kindling_testkit::update::{
    build_tesserax_routes, make_manifest, make_tarball, serve_updates, sha256_hex, sign_bytes,
    sign_manifest, spawn_mock_http, state_with_versions, watch_tesserax,
};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

mod updates_test;

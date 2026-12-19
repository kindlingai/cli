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

use kindling_core::{metrics::MetricsStore, paths::Paths, proto::UpdateSpec};
use kindling_runtime::supervisor::Supervisor;
use std::{path::PathBuf, sync::Arc};
pub async fn watch_tesserax(
    paths: &Paths,
    base_url: &str,
    pubkey: ReleaseKeyring,
    origin: InstallOrigin,
    (platform, backend): (&str, &str),
    (version, now): (&str, bool),
    (window_ms, poll_ms): (u64, u64),
) {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let metrics = MetricsStore::new();
    let supervisor = Supervisor::new(
        paths.clone(),
        paths.tesserax_bin(),
        "0.6.11".to_string(),
        true,
        0,
        false,
        metrics,
    );
    let idle = IdleTracker::new();
    let busy_guard = (!now).then(|| idle.begin());
    let (_update_tx, update_rx) = watch::channel(Some(UpdateSpec {
        version: version.to_string(),
        now,
        channel: Some("stable".to_string()),
        tesserax_version: Some("0.7.0".to_string()),
    }));
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let watcher = tokio::spawn(run_update_watcher_full(
        client,
        base_url.to_string(),
        paths.clone(),
        origin,
        backend.to_string(),
        "0.6.11".to_string(),
        Some(platform.to_string()),
        Arc::clone(&supervisor),
        idle,
        pubkey,
        "0.2.0".to_string(),
        Duration::from_millis(window_ms),
        Duration::from_millis(poll_ms),
        update_rx,
        shutdown_tx,
        shutdown_rx.clone(),
    ));

    if let Some(busy_guard) = busy_guard {
        // tesserax downloads during the request. Restart awaits idle.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !*shutdown_rx.borrow(),
            "must not restart while request is in flight"
        );

        drop(busy_guard);
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while !*shutdown_rx.borrow() {
            shutdown_rx.changed().await.unwrap();
        }
    })
    .await
    .expect(if now {
        "tesserax component update should trigger clean restart"
    } else {
        "should restart once idle window elapses"
    });
    watcher.await.unwrap();
}

pub fn current_link(paths: &Paths, want: &str) {
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions").join(want)
    );
}

pub fn unchanged(p: &Package) {
    current_link(&p.paths, p.current);
    assert!(!p.paths.versions_dir().join("0.2.0").exists());
}

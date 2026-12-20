#![cfg(unix)]
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::{SigningKey, VerifyingKey};
use kindling_commands::update::*;
use kindling_components::{
    components::{COMPONENT_TESSERAX, read_component_current_version},
    resolve_installed_tesserax_version,
};
use kindling_daemon::proxy::IdleTracker;
use kindling_local::install_origin::{HOMEBREW_UPGRADE_CMD, InstallOrigin, NPM_UPGRADE_CMD};
use kindling_testkit::commands::update::*;
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio::sync::watch;

mod updates_test;

use kindling_local::paths::Paths;

async fn expect_restart(mut watcher: EngineWatcher) {
    if let Some(busy_guard) = watcher.busy.take() {
        // tesserax downloads during the request. Restart awaits idle.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !*watcher.shutdown.borrow(),
            "must not restart while request is in flight"
        );

        drop(busy_guard);
    }
    let stopped = watcher.shutdown.wait_for(|stop| *stop);
    tokio::time::timeout(Duration::from_secs(5), stopped)
        .await
        .expect("component update should restart once idle")
        .unwrap();
    watcher.task.await.unwrap();
}

pub fn current_link(paths: &Paths, want: &str) {
    let link = fs::read_link(paths.current_dir()).unwrap();
    assert_eq!(link, PathBuf::from("versions").join(want));
}

pub fn unchanged(p: &Package) {
    current_link(&p.paths, p.current);
    assert!(!p.paths.versions_dir().join("0.2.0").exists());
}

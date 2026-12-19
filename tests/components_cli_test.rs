#![cfg(unix)]

use kindling::components::repoint_component_current;
use kindling::install_origin::{HOMEBREW_UPGRADE_CMD, NPM_UPGRADE_CMD};
use kindling::paths::{InstallMode, Paths};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_state_dir(prefix: &str) -> (PathBuf, Paths) {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "kindling-components-cli-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (root, paths)
}

fn kindling_bin() -> &'static str {
    env!("CARGO_BIN_EXE_kindling")
}

#[test]
fn components_status_output() {
    let (root, paths) = temp_state_dir("status-verify");
    check_empty(&root);
    stage_unsigned(&paths);
    check_active(&root);
    reject_unsigned(&root);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn prints_manager_commands() {
    let (root, _paths) = temp_state_dir("update-origin");
    for (origin, expected) in [("homebrew", HOMEBREW_UPGRADE_CMD), ("npm", NPM_UPGRADE_CMD)] {
        let stdout = update_output(&root, origin);
        assert!(
            stdout.contains(expected),
            "{origin}: expected {expected} in {stdout}"
        );
    }
    let _ = fs::remove_dir_all(&root);
}

fn check_empty(root: &Path) {
    // Empty state: lists 5 components, verify exits 0.
    let status_out = Command::new(kindling_bin())
        .args(["system", "components", "status", "--state-dir"])
        .arg(root)
        .output()
        .expect("run kindling components status");
    assert!(
        status_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&status_out.stdout);
    for comp in ["tesserax", "model-loader", "mentat", "exlr8enc", "realmark"] {
        assert!(
            stdout.contains(comp),
            "expected `{comp}` in output:\n{stdout}"
        );
    }

    let verify_empty = Command::new(kindling_bin())
        .args(["system", "components", "verify", "--state-dir"])
        .arg(root)
        .output()
        .expect("run kindling components verify");
    assert!(verify_empty.status.success());
    assert!(
        String::from_utf8_lossy(&verify_empty.stdout).contains("No components installed"),
        "stdout: {}",
        String::from_utf8_lossy(&verify_empty.stdout)
    );
}

fn stage_unsigned(paths: &Paths) {
    // Unsigned fake: status reflects it, verify fails.
    let vdir = paths.component_version_dir("tesserax", "0.6.12");
    fs::create_dir_all(&vdir).unwrap();
    let bin = vdir.join("tesserax");
    fs::write(&bin, b"#!/bin/sh\necho fake\n").unwrap();
    let mut perms = fs::metadata(&bin).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&bin, perms).unwrap();
    repoint_component_current(paths, "tesserax", "0.6.12").unwrap();
}

fn check_active(root: &Path) {
    let status_json = Command::new(kindling_bin())
        .args(["system", "components", "status", "--json", "--state-dir"])
        .arg(root)
        .output()
        .expect("run kindling components status --json");
    assert!(status_json.status.success());
    let parsed: serde_json::Value =
        serde_json::from_slice(&status_json.stdout).expect("valid JSON status");
    let entries = parsed.as_array().expect("status JSON array");
    let tesserax_entry = entries
        .iter()
        .find(|e| e["name"] == "tesserax")
        .expect("tesserax entry");
    assert_eq!(tesserax_entry["active_version"], "0.6.12");
}

fn reject_unsigned(root: &Path) {
    let verify_fail = Command::new(kindling_bin())
        .args(["system", "components", "verify", "--state-dir"])
        .arg(root)
        .output()
        .expect("run kindling components verify on unsigned component");
    assert!(
        !verify_fail.status.success(),
        "unsigned component must fail verify"
    );
    let verify_stdout = String::from_utf8_lossy(&verify_fail.stdout);
    assert!(
        verify_stdout.contains("tesserax 0.6.12: FAILED"),
        "got: {verify_stdout}"
    );
}

fn update_output(root: &Path, origin: &str) -> String {
    let output = Command::new(kindling_bin())
        .env("KINDLING_INSTALL_ORIGIN", origin)
        .env("KINDLING_PORTAL_URL", "http://127.0.0.1:9")
        .args(["update", "--state-dir"])
        .arg(root)
        .output()
        .expect("run kindling update for package manager");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

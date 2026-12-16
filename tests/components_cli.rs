#![cfg(unix)]

use kindling::components::repoint_component_current;
use kindling::install_origin::{HOMEBREW_UPGRADE_CMD, NPM_UPGRADE_CMD};
use kindling::paths::{InstallMode, Paths};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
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
fn cli_components_status_and_verify_output() {
    let (root, paths) = temp_state_dir("status-verify");

    // Empty state: status lists all 5 allowed components, verify exits 0 with no installed components.
    let status_out = Command::new(kindling_bin())
        .args(["system", "components", "status", "--state-dir"])
        .arg(&root)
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
        .arg(&root)
        .output()
        .expect("run kindling components verify");
    assert!(verify_empty.status.success());
    assert!(
        String::from_utf8_lossy(&verify_empty.stdout).contains("No components installed"),
        "stdout: {}",
        String::from_utf8_lossy(&verify_empty.stdout)
    );

    // Install an unsigned fake component binary: status --json reflects it, verify fails non-zero.
    let vdir = paths.component_version_dir("tesserax", "0.6.12");
    fs::create_dir_all(&vdir).unwrap();
    let bin = vdir.join("tesserax");
    fs::write(&bin, b"#!/bin/sh\necho fake\n").unwrap();
    let mut perms = fs::metadata(&bin).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&bin, perms).unwrap();
    repoint_component_current(&paths, "tesserax", "0.6.12").unwrap();

    let status_json = Command::new(kindling_bin())
        .args(["system", "components", "status", "--json", "--state-dir"])
        .arg(&root)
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

    let verify_fail = Command::new(kindling_bin())
        .args(["system", "components", "verify", "--state-dir"])
        .arg(&root)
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

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn cli_update_prints_exact_package_manager_commands_for_homebrew_and_npm() {
    let (root, _paths) = temp_state_dir("update-origin");

    let brew_out = Command::new(kindling_bin())
        .env("KINDLING_INSTALL_ORIGIN", "homebrew")
        .env("KINDLING_PORTAL_URL", "http://127.0.0.1:9")
        .args(["update", "--state-dir"])
        .arg(&root)
        .output()
        .expect("run kindling update as homebrew");
    assert!(
        brew_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&brew_out.stderr)
    );
    let brew_stdout = String::from_utf8_lossy(&brew_out.stdout);
    assert!(
        brew_stdout.contains(HOMEBREW_UPGRADE_CMD),
        "expected brew upgrade command in:\n{brew_stdout}"
    );

    let npm_out = Command::new(kindling_bin())
        .env("KINDLING_INSTALL_ORIGIN", "npm")
        .env("KINDLING_PORTAL_URL", "http://127.0.0.1:9")
        .args(["update", "--state-dir"])
        .arg(&root)
        .output()
        .expect("run kindling update as npm");
    assert!(
        npm_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&npm_out.stderr)
    );
    let npm_stdout = String::from_utf8_lossy(&npm_out.stdout);
    assert!(
        npm_stdout.contains(NPM_UPGRADE_CMD),
        "expected npm upgrade command in:\n{npm_stdout}"
    );

    let _ = fs::remove_dir_all(&root);
}

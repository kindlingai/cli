pub(crate) use kindling_testkit::components::*;
use kindling_testkit::kindling_bin;
use std::path::Path;
use std::process::Command;
pub fn check_empty(root: &Path) {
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

pub fn check_active(root: &Path) {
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

pub fn reject_unsigned(root: &Path) {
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

pub fn update_output(root: &Path, origin: &str) -> String {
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

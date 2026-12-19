pub(crate) use kindling_testkit::components::*;
use kindling_testkit::{kindling_bin, standalone::run_cli};
use std::path::Path;
use std::process::Command;
pub fn check_empty(root: &Path) {
    // Empty state: lists 5 components, verify exits 0.
    let status_out = run_cli(root, &["system", "components", "status", "--state-dir"]);
    crate::assert_success(&status_out, "components status");
    let stdout = String::from_utf8_lossy(&status_out.stdout);
    for comp in ["tesserax", "model-loader", "mentat", "exlr8enc", "realmark"] {
        assert!(
            stdout.contains(comp),
            "expected `{comp}` in output:\n{stdout}"
        );
    }

    let verify_empty = run_cli(root, &["system", "components", "verify", "--state-dir"]);
    assert!(verify_empty.status.success());
    let empty = String::from_utf8_lossy(&verify_empty.stdout);
    assert!(empty.contains("No components installed"), "{empty}");
}

pub fn check_active(root: &Path) {
    let status_json = run_cli(
        root,
        &["system", "components", "status", "--json", "--state-dir"],
    );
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
    let verify_fail = run_cli(root, &["system", "components", "verify", "--state-dir"]);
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
    crate::assert_success(&output, "update");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

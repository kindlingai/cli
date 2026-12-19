#![cfg(unix)]

use kindling::install_origin::{HOMEBREW_UPGRADE_CMD, NPM_UPGRADE_CMD};
use kindling_testkit::components::{
    check_active, check_empty, reject_unsigned, stage_unsigned, temp_state_dir, update_output,
};
use std::fs;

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

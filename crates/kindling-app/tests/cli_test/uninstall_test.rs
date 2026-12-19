#![cfg(unix)]

use kindling_commands::uninstall::{
    HostEnv, LINUX_SYSTEM_SERVICE_PATH, LINUX_SYSTEM_STATE_DIR, SYSTEM_BIN_LINK, build_plan,
    execute_plan, resolve_mode,
};
use kindling_core::paths::InstallMode;
use kindling_testkit::uninstall::{
    RecordingRunner, check_agent, check_daemon, check_order, check_preserved, check_service_users,
    check_systemd, check_user_paths, check_user_units, check_xdg, installed_service, mac_host,
    repeat_removal, system_host, temp_dir, uninstalled_host, unrelated_link, user_host,
};
use std::fs;
use std::path::PathBuf;
use std::process::Command;

#[test]
fn linux_system_plan() {
    let env = system_host();
    let plan = build_plan(&env, InstallMode::System, None, false).unwrap();
    assert_eq!(plan.service_file, PathBuf::from(LINUX_SYSTEM_SERVICE_PATH));
    assert_eq!(plan.bin_link, PathBuf::from(SYSTEM_BIN_LINK));
    assert_eq!(plan.state_dir, PathBuf::from(LINUX_SYSTEM_STATE_DIR));
    check_systemd(&plan);
    assert!(!plan.purge);
}

#[test]
fn linux_user_plan() {
    let env_default = user_host();
    let plan = build_plan(&env_default, InstallMode::User, None, true).unwrap();
    check_user_paths(&plan);
    check_user_units(&plan);
    assert!(plan.purge);
    check_xdg(env_default);
}

#[test]
fn macos_plans_match() {
    let env_sys = mac_host();
    check_daemon(&env_sys);
    check_agent(&env_sys);
}

#[test]
fn resolves_uninstall_mode() {
    let base = uninstalled_host();
    assert_eq!(resolve_mode(&base, true, false), InstallMode::System);
    assert_eq!(resolve_mode(&base, false, true), InstallMode::User);
    let root_env = HostEnv {
        euid: 0,
        ..base.clone()
    };
    assert_eq!(resolve_mode(&root_env, false, false), InstallMode::System);
    check_service_users(base);
}

#[test]
fn no_purge_keeps() {
    let root = temp_dir("no-purge");
    let plan = installed_service(&root);
    let runner = RecordingRunner::new(Some(plan.service_file.clone()));
    let report = execute_plan(&plan, &runner).unwrap();
    assert!(report.service_file_removed);
    assert!(report.bin_link_removed);
    assert!(!report.state_dir_purged);
    check_preserved(&plan);
    check_order(&runner);
    repeat_removal(&plan);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn purge_spares_symlinks() {
    let root = temp_dir("purge");
    let plan = unrelated_link(&root);
    let runner = RecordingRunner::new(Some(plan.service_file.clone()));
    let report = execute_plan(&plan, &runner).unwrap();
    assert!(report.service_file_removed);
    assert!(
        !report.bin_link_removed,
        "symlink pointing to unrelated tool must not be deleted"
    );
    assert!(fs::symlink_metadata(&plan.bin_link).is_ok());
    assert!(report.state_dir_purged);
    assert!(
        !plan.state_dir.exists(),
        "state dir must be removed with --purge"
    );
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn uninstall_flags_parse() {
    let help = Command::new(env!("CARGO_BIN_EXE_kindling"))
        .args(["uninstall", "--help"])
        .output()
        .expect("run kindling uninstall --help");
    assert!(help.status.success());
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("--purge"));
    assert!(stdout.contains("--system"));
    assert!(stdout.contains("--user"));
    assert!(stdout.contains("--state-dir"));
    let conflict = Command::new(env!("CARGO_BIN_EXE_kindling"))
        .args(["uninstall", "--system", "--user"])
        .output()
        .expect("run conflicting flags");
    assert!(!conflict.status.success());
}

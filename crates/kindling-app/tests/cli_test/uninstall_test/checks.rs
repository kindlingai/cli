use kindling::paths::InstallMode;
use kindling::uninstall::{
    CommandSpec, HostEnv, MACOS_SYSTEM_PLIST_PATH, MACOS_SYSTEM_STATE_DIR, Platform,
    SYSTEM_BIN_LINK, UninstallPlan, build_plan, execute_plan, resolve_mode,
};
pub(crate) use kindling_testkit::uninstall::*;
use std::fs;
use std::path::PathBuf;
pub fn check_systemd(plan: &UninstallPlan) {
    assert_eq!(
        plan.pre_remove_commands,
        vec![CommandSpec::new(
            "systemctl",
            &["disable", "--now", "kindling"],
            true
        )]
    );
    assert_eq!(
        plan.post_remove_commands,
        vec![CommandSpec::new("systemctl", &["daemon-reload"], true)]
    );
}

pub fn check_user_paths(plan: &UninstallPlan) {
    assert_eq!(
        plan.service_file,
        PathBuf::from("/home/alice/.config/systemd/user/kindling.service")
    );
    assert_eq!(
        plan.bin_link,
        PathBuf::from("/home/alice/.local/bin/kindling")
    );
    assert_eq!(
        plan.state_dir,
        PathBuf::from("/home/alice/.local/share/kindling")
    );
}

pub fn check_user_units(plan: &UninstallPlan) {
    assert_eq!(
        plan.pre_remove_commands,
        vec![CommandSpec::new(
            "systemctl",
            &["--user", "disable", "--now", "kindling"],
            true
        )]
    );
    assert_eq!(
        plan.post_remove_commands,
        vec![CommandSpec::new(
            "systemctl",
            &["--user", "daemon-reload"],
            true
        )]
    );
}

pub fn check_xdg(env_default: HostEnv) {
    let env_xdg = HostEnv {
        xdg_config_home: Some(PathBuf::from("/custom/cfg")),
        xdg_data_home: Some(PathBuf::from("/custom/data")),
        ..env_default
    };
    let plan_xdg = build_plan(&env_xdg, InstallMode::User, None, false).unwrap();
    assert_eq!(
        plan_xdg.service_file,
        PathBuf::from("/custom/cfg/systemd/user/kindling.service")
    );
    assert_eq!(plan_xdg.state_dir, PathBuf::from("/custom/data/kindling"));
}

pub fn check_daemon(env_sys: &HostEnv) {
    let sys_plan = build_plan(env_sys, InstallMode::System, None, false).unwrap();
    assert_eq!(
        sys_plan.service_file,
        PathBuf::from(MACOS_SYSTEM_PLIST_PATH)
    );
    assert_eq!(sys_plan.bin_link, PathBuf::from(SYSTEM_BIN_LINK));
    assert_eq!(sys_plan.state_dir, PathBuf::from(MACOS_SYSTEM_STATE_DIR));
    assert_eq!(
        sys_plan.pre_remove_commands,
        vec![CommandSpec::new(
            "launchctl",
            &["bootout", "system", MACOS_SYSTEM_PLIST_PATH],
            true
        )]
    );
    assert!(sys_plan.post_remove_commands.is_empty());
}

pub fn check_agent(env_sys: &HostEnv) {
    let user_plan = build_plan(env_sys, InstallMode::User, None, true).unwrap();
    assert_eq!(
        user_plan.service_file,
        PathBuf::from("/Users/alice/Library/LaunchAgents/dev.kindlingai.kindling.plist")
    );
    assert_eq!(
        user_plan.bin_link,
        PathBuf::from("/Users/alice/.local/bin/kindling")
    );
    assert_eq!(
        user_plan.state_dir,
        PathBuf::from("/Users/alice/Library/Application Support/Kindling")
    );
    assert_eq!(
        user_plan.pre_remove_commands,
        vec![CommandSpec::new(
            "launchctl",
            &[
                "bootout",
                "gui/501",
                "/Users/alice/Library/LaunchAgents/dev.kindlingai.kindling.plist"
            ],
            true
        )]
    );
    assert!(user_plan.post_remove_commands.is_empty());
}

pub fn check_service_users(base: HostEnv) {
    let svc_linux = HostEnv {
        effective_user: Some("kindling".to_string()),
        ..base.clone()
    };
    assert_eq!(resolve_mode(&svc_linux, false, false), InstallMode::System);

    let svc_macos = HostEnv {
        platform: Platform::MacOs,
        effective_user: Some("_kindling".to_string()),
        ..base
    };
    assert_eq!(resolve_mode(&svc_macos, false, false), InstallMode::System);
}

pub fn check_preserved(plan: &UninstallPlan) {
    assert!(!plan.service_file.exists());
    assert!(fs::symlink_metadata(&plan.bin_link).is_err());
    assert!(
        plan.state_dir.exists(),
        "state dir must be preserved without --purge"
    );
    assert!(plan.state_dir.join("token").exists());
}

pub fn check_order(runner: &RecordingRunner) {
    // Pre-remove saw the service file, post-remove didn't.
    let calls = runner.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0.args, vec!["disable", "--now", "kindling"]);
    assert!(
        calls[0].1,
        "pre-remove command must run before deleting service file"
    );
    assert_eq!(calls[1].0.args, vec!["daemon-reload"]);
    assert!(
        !calls[1].1,
        "post-remove command must run after deleting service file"
    );
}

pub fn repeat_removal(plan: &UninstallPlan) {
    // Re-running when everything is already removed succeeds cleanly.
    let runner2 = RecordingRunner::new(None);
    let report2 = execute_plan(plan, &runner2).unwrap();
    assert!(!report2.service_file_removed);
    assert!(!report2.bin_link_removed);
    assert!(!report2.state_dir_purged);
}

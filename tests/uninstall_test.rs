#![cfg(unix)]

use anyhow::Result;
use kindling::paths::InstallMode;
use kindling::uninstall::{
    CommandRunner, CommandSpec, HostEnv, LINUX_SYSTEM_SERVICE_PATH, LINUX_SYSTEM_STATE_DIR,
    MACOS_SYSTEM_PLIST_PATH, MACOS_SYSTEM_STATE_DIR, Platform, SYSTEM_BIN_LINK, UninstallPlan,
    build_plan, execute_plan, resolve_mode,
};
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-uninstall-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

struct RecordingRunner {
    service_file_to_observe: Option<PathBuf>,
    recorded: Mutex<Vec<(CommandSpec, bool)>>,
}

impl RecordingRunner {
    fn new(service_file_to_observe: Option<PathBuf>) -> Self {
        Self {
            service_file_to_observe,
            recorded: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<(CommandSpec, bool)> {
        self.recorded.lock().unwrap().clone()
    }
}

impl CommandRunner for RecordingRunner {
    fn run(&self, cmd: &CommandSpec) -> Result<()> {
        let existed = self
            .service_file_to_observe
            .as_ref()
            .is_some_and(|p| p.exists());
        self.recorded.lock().unwrap().push((cmd.clone(), existed));
        Ok(())
    }
}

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

fn system_host() -> HostEnv {
    HostEnv {
        platform: Platform::Linux,
        home: Some(PathBuf::from("/home/alice")),
        xdg_data_home: None,
        xdg_config_home: None,
        uid: 1000,
        euid: 0,
        effective_user: Some("root".to_string()),
    }
}

fn check_systemd(plan: &UninstallPlan) {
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

fn user_host() -> HostEnv {
    HostEnv {
        platform: Platform::Linux,
        home: Some(PathBuf::from("/home/alice")),
        xdg_data_home: None,
        xdg_config_home: None,
        uid: 1000,
        euid: 1000,
        effective_user: Some("alice".to_string()),
    }
}

fn check_user_paths(plan: &UninstallPlan) {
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

fn check_user_units(plan: &UninstallPlan) {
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

fn check_xdg(env_default: HostEnv) {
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

fn mac_host() -> HostEnv {
    HostEnv {
        platform: Platform::MacOs,
        home: Some(PathBuf::from("/Users/alice")),
        xdg_data_home: None,
        xdg_config_home: None,
        uid: 501,
        euid: 0,
        effective_user: Some("root".to_string()),
    }
}

fn check_daemon(env_sys: &HostEnv) {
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

fn check_agent(env_sys: &HostEnv) {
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

fn uninstalled_host() -> HostEnv {
    HostEnv {
        platform: Platform::Linux,
        home: Some(PathBuf::from("/nonexistent-home-kindling-test")),
        xdg_data_home: None,
        xdg_config_home: None,
        uid: 1000,
        euid: 1000,
        effective_user: Some("alice".to_string()),
    }
}

fn check_service_users(base: HostEnv) {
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

fn installed_service(root: &Path) -> UninstallPlan {
    let state_dir = root.join("state");
    let service_file = root.join("etc/kindling.service");
    let bin_dir = root.join("bin");
    let bin_link = bin_dir.join("kindling");
    let current_bin = state_dir.join("current/kindling");

    fs::create_dir_all(service_file.parent().unwrap()).unwrap();
    fs::create_dir_all(current_bin.parent().unwrap()).unwrap();
    fs::create_dir_all(&bin_dir).unwrap();
    fs::write(&service_file, "[Unit]\nDescription=Kindling\n").unwrap();
    fs::write(&current_bin, b"binary").unwrap();
    fs::write(state_dir.join("token"), "kdm_secret\n").unwrap();
    symlink(&current_bin, &bin_link).unwrap();

    UninstallPlan {
        mode: InstallMode::System,
        platform: Platform::Linux,
        pre_remove_commands: vec![CommandSpec::new(
            "systemctl",
            &["disable", "--now", "kindling"],
            true,
        )],
        service_file: service_file.clone(),
        post_remove_commands: vec![CommandSpec::new("systemctl", &["daemon-reload"], true)],
        bin_link: bin_link.clone(),
        state_dir: state_dir.clone(),
        purge: false,
    }
}

fn check_preserved(plan: &UninstallPlan) {
    assert!(!plan.service_file.exists());
    assert!(fs::symlink_metadata(&plan.bin_link).is_err());
    assert!(
        plan.state_dir.exists(),
        "state dir must be preserved without --purge"
    );
    assert!(plan.state_dir.join("token").exists());
}

fn check_order(runner: &RecordingRunner) {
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

fn repeat_removal(plan: &UninstallPlan) {
    // Re-running when everything is already removed succeeds cleanly.
    let runner2 = RecordingRunner::new(None);
    let report2 = execute_plan(plan, &runner2).unwrap();
    assert!(!report2.service_file_removed);
    assert!(!report2.bin_link_removed);
    assert!(!report2.state_dir_purged);
}

fn unrelated_link(root: &Path) -> UninstallPlan {
    let state_dir = root.join("state");
    let service_file = root.join("LaunchAgents/dev.kindlingai.kindling.plist");
    let bin_dir = root.join("bin");
    let bin_link = bin_dir.join("kindling");
    let unrelated_target = root.join("other-tool");

    fs::create_dir_all(service_file.parent().unwrap()).unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&bin_dir).unwrap();
    fs::write(&service_file, "<plist/>").unwrap();
    fs::write(state_dir.join("desired.json"), "{}").unwrap();
    fs::write(&unrelated_target, b"not-kindling").unwrap();
    symlink(&unrelated_target, &bin_link).unwrap();

    UninstallPlan {
        mode: InstallMode::User,
        platform: Platform::MacOs,
        pre_remove_commands: vec![CommandSpec::new(
            "launchctl",
            &["bootout", "gui/501", &service_file.to_string_lossy()],
            true,
        )],
        service_file: service_file.clone(),
        post_remove_commands: vec![],
        bin_link: bin_link.clone(),
        state_dir: state_dir.clone(),
        purge: true,
    }
}

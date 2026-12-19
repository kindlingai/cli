use anyhow::Result;
use kindling::paths::InstallMode;
use kindling::uninstall::{CommandRunner, CommandSpec, HostEnv, Platform, UninstallPlan};
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

pub fn temp_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-uninstall-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

pub struct RecordingRunner {
    pub service_file_to_observe: Option<PathBuf>,
    pub recorded: Mutex<Vec<(CommandSpec, bool)>>,
}

impl RecordingRunner {
    pub fn new(service_file_to_observe: Option<PathBuf>) -> Self {
        Self {
            service_file_to_observe,
            recorded: Mutex::new(Vec::new()),
        }
    }

    pub fn calls(&self) -> Vec<(CommandSpec, bool)> {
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

pub fn system_host() -> HostEnv {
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

pub fn user_host() -> HostEnv {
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

pub fn mac_host() -> HostEnv {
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

pub fn uninstalled_host() -> HostEnv {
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

pub fn installed_service(root: &Path) -> UninstallPlan {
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

pub fn unrelated_link(root: &Path) -> UninstallPlan {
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

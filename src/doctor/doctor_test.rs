use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

#[tokio::test]
async fn reports_without_tesserax() {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kindling-doctor-test-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let report = collect_doctor_report(&paths, Some(Path::new("/nonexistent/tesserax"))).await;
    assert_eq!(report.os, std::env::consts::OS);
    assert_eq!(report.arch, std::env::consts::ARCH);
    assert!(!report.daemon.running);
    assert_eq!(report.daemon.mode, "standalone");

    let json_str = serde_json::to_string_pretty(&report).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
    assert_eq!(parsed["os"], std::env::consts::OS);
    assert_eq!(parsed["daemon"]["running"], false);

    let text = format_doctor_report(&report);
    assert!(text.contains("Backend:"));
    assert!(text.contains("Daemon: stopped"));

    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn flags_unreadable_token() {
    use std::os::unix::fs::PermissionsExt;
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("kindling-doctor-token-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::write(paths.token_file(), "kdm_token\n").unwrap();
    fs::set_permissions(paths.token_file(), fs::Permissions::from_mode(0o000)).unwrap();

    // Root ignores mode bits, so only unprivileged runs apply.
    if fs::File::open(paths.token_file()).is_err() {
        let report = collect_doctor_report(&paths, Some(Path::new("/nonexistent/tesserax"))).await;
        let tip = report.tips.iter().find(|t| t.check == "token").unwrap();
        assert_eq!(tip.severity, "error");
        assert!(tip.remediation.as_deref().unwrap().contains("chmod 600"));
    }

    fs::set_permissions(paths.token_file(), fs::Permissions::from_mode(0o600)).unwrap();
    let report = collect_doctor_report(&paths, Some(Path::new("/nonexistent/tesserax"))).await;
    assert!(report.tips.iter().all(|t| t.check != "token"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn old_systemd_advice() {
    let path = PathBuf::from("/etc/systemd/system/kindling.service");
    let files = [(path.clone(), "[Service]\nRestartSteps=10\n".to_string())];
    for version in [
        "systemd 254",
        "systemd 255",
        "systemd abc",
        "systemd +249",
        "",
    ] {
        assert!(restart_backoff_tip_for(InstallMode::System, &files, version).is_none());
    }
    let version = "systemd 249 (249.11-0ubuntu3.12)\n+PAM\n";
    let tip = restart_backoff_tip_for(InstallMode::System, &files, version).unwrap();
    let cmd = tip.remediation.unwrap();
    assert!(cmd.contains("sudo sed") && cmd.ends_with("sudo systemctl daemon-reload"));
    let clean = [(
        path,
        "[Service]\n#RestartSteps=10\nRestartSec=2\n".to_string(),
    )];
    assert!(restart_backoff_tip_for(InstallMode::System, &clean, version).is_none());
}

#[cfg(unix)]
#[test]
fn repair_backs_up() {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("user's unit-{}-{n}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let unit = dir.join("kindling.service");
    let dropin = dir.join("custom.conf");
    let files = [
        (
            unit.clone(),
            "[Service]\nRestartSteps=10\nRestartSec=2\n".to_string(),
        ),
        (
            dropin.clone(),
            "[Service]\n  RestartMaxDelaySec = 60\n# mine\n".to_string(),
        ),
    ];
    for (path, text) in &files {
        fs::write(path, text).unwrap();
    }
    let tip = restart_backoff_tip_for(InstallMode::User, &files, "systemd 249").unwrap();
    let cmd = tip.remediation.unwrap();
    let repair = cmd
        .strip_prefix("Run: ")
        .unwrap()
        .strip_suffix(" && systemctl --user daemon-reload")
        .unwrap();
    assert!(!repair.contains("sudo"));
    assert!(
        std::process::Command::new("sh")
            .args(["-c", repair])
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(
        fs::read_to_string(unit).unwrap(),
        "[Service]\nRestartSec=2\n"
    );
    assert_eq!(fs::read_to_string(dropin).unwrap(), "[Service]\n# mine\n");
    for (path, original) in files {
        let prefix = format!("{}.bak-", path.display());
        let backup = fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|entry| entry.path())
            .find(|p| p.to_string_lossy().starts_with(&prefix))
            .unwrap();
        assert_eq!(fs::read_to_string(backup).unwrap(), original);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn tip_names_user() {
    let paths = Paths::with_root(PathBuf::from("/var/lib/kindling"), InstallMode::System);
    let tip = token_tip(
        &paths,
        TokenProblem::WrongOwner {
            owner_uid: 0,
            expected_uid: 999,
        },
    );
    let user = system_user_name();
    let token = Path::new("/var/lib/kindling").join("token");
    assert!(tip.message.contains(&format!("not owned by {user}")));
    assert!(
        tip.remediation
            .unwrap()
            .contains(&format!("sudo chown {user}:{user} {}", token.display()))
    );
}

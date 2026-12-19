use super::*;
use crate::paths::InstallMode;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_paths(label: &str) -> (PathBuf, Paths) {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "kindling-origin-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (root, paths)
}

#[test]
fn detects_homebrew_paths() {
    let (root, paths) = temp_paths("brew");
    for path in [
        "/opt/homebrew/Cellar/kindling/0.3.0/bin/kindling",
        "/usr/local/Cellar/kindling/0.3.0/bin/kindling",
        "/home/linuxbrew/.linuxbrew/Cellar/kindling/0.3.0/bin/kindling",
    ] {
        let origin = detect_install_origin_with(Some(Path::new(path)), &paths, None);
        assert_eq!(origin, InstallOrigin::Homebrew, "failed for {path}");
        assert_eq!(origin.upgrade_command(), Some(HOMEBREW_UPGRADE_CMD));
        assert!(!origin.is_self_managed());
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn detects_npm() {
    let (root, paths) = temp_paths("npm");
    let npm_exe =
        Path::new("/usr/local/lib/node_modules/@kindlingai/cli-darwin-arm64/bin/kindling");
    let origin = detect_install_origin_with(Some(npm_exe), &paths, None);
    assert_eq!(origin, InstallOrigin::Npm);
    assert_eq!(origin.upgrade_command(), Some(NPM_UPGRADE_CMD));

    let env_origin = detect_install_origin_with(
        Some(Path::new("/usr/local/bin/kindling")),
        &paths,
        Some("npm"),
    );
    assert_eq!(env_origin, InstallOrigin::Npm);
    let _ = fs::remove_dir_all(&root);
}

#[cfg(windows)]
#[test]
fn service_keeps_cli() {
    let (root, user) = temp_paths("service");
    let exe = user.versions_dir().join("1.0.0").join("kindling.exe");
    let service = Paths::with_root(root.clone(), InstallMode::System);
    assert_eq!(
        detect_install_origin_with(Some(&exe), &service, Some("self_managed")),
        InstallOrigin::External
    );
    assert_eq!(
        detect_install_origin_with(Some(&exe), &user, None),
        InstallOrigin::SelfManaged
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn detects_self_managed() {
    let (root, paths) = temp_paths("self");
    let ver_dir = paths.versions_dir().join("0.3.0");
    fs::create_dir_all(&ver_dir).unwrap();
    let exe = ver_dir.join("kindling");
    fs::write(&exe, b"bin").unwrap();

    let origin = detect_install_origin_with(Some(&exe), &paths, None);
    assert_eq!(origin, InstallOrigin::SelfManaged);
    assert_eq!(origin.as_str(), "self_managed");
    assert!(origin.is_self_managed());
    assert_eq!(origin.upgrade_command(), None);

    // External exe without metadata => External.
    let ext = detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
    assert_eq!(ext, InstallOrigin::External);

    // Metadata file overrides External fallback.
    fs::write(
        paths.install_origin_file(),
        r#"{"origin":"homebrew","channel":"stable"}"#,
    )
    .unwrap();
    let from_meta = detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
    assert_eq!(from_meta, InstallOrigin::Homebrew);

    fs::write(paths.install_origin_file(), r#"{"origin":"npm"}"#).unwrap();
    let from_npm_meta =
        detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
    assert_eq!(from_npm_meta, InstallOrigin::Npm);

    fs::write(paths.install_origin_file(), r#"{"origin":"self"}"#).unwrap();
    let from_self_meta =
        detect_install_origin_with(Some(Path::new("/usr/bin/kindling")), &paths, None);
    assert_eq!(from_self_meta, InstallOrigin::SelfManaged);

    let _ = fs::remove_dir_all(&root);
}

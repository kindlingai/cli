use super::*;
use crate::paths::InstallMode;
use InstallOrigin::{External, Homebrew, Npm, SelfManaged};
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

fn check_origin(paths: &Paths, exe: &Path, env: Option<&str>, expected: InstallOrigin) {
    let origin = detect_install_origin_with(Some(exe), paths, env);
    assert_eq!(origin, expected, "{exe:?} env={env:?}");
    let command = match expected {
        Homebrew => Some(HOMEBREW_UPGRADE_CMD),
        Npm => Some(NPM_UPGRADE_CMD),
        SelfManaged | External => None,
    };
    assert_eq!(origin.upgrade_command(), command, "{exe:?}");
    assert_eq!(origin.is_self_managed(), expected == SelfManaged, "{exe:?}");
    if expected == SelfManaged {
        assert_eq!(origin.as_str(), "self_managed");
    }
}

#[test]
fn detects_package_managers() {
    let (root, paths) = temp_paths("packages");
    let npm = "/usr/local/lib/node_modules/@kindlingai/cli-darwin-arm64/bin/kindling";
    let apple = "/opt/homebrew/Cellar/kindling/0.3.0/bin/kindling";
    let intel = "/usr/local/Cellar/kindling/0.3.0/bin/kindling";
    let linux = "/home/linuxbrew/.linuxbrew/Cellar/kindling/0.3.0/bin/kindling";
    for (path, env, expected) in [
        (apple, None, Homebrew),
        (intel, None, Homebrew),
        (linux, None, Homebrew),
        (npm, None, Npm),
        ("/usr/local/bin/kindling", Some("npm"), Npm),
    ] {
        check_origin(&paths, Path::new(path), env, expected);
    }
    let _ = fs::remove_dir_all(root);
}

#[cfg(windows)]
#[test]
fn service_keeps_cli() {
    let (root, user) = temp_paths("service");
    let exe = user.versions_dir().join("1.0.0").join("kindling.exe");
    let service = Paths::with_root(root.clone(), InstallMode::System);
    check_origin(&service, &exe, Some("self_managed"), External);
    check_origin(&user, &exe, None, SelfManaged);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn detects_self_managed() {
    let (root, paths) = temp_paths("self");
    let ver_dir = paths.versions_dir().join("0.3.0");
    fs::create_dir_all(&ver_dir).unwrap();
    let exe = ver_dir.join("kindling");
    fs::write(&exe, b"bin").unwrap();
    check_origin(&paths, &exe, None, SelfManaged);
    let external = Path::new("/usr/bin/kindling");
    check_origin(&paths, external, None, External);
    for (metadata, expected) in [
        (r#"{"origin":"homebrew","channel":"stable"}"#, Homebrew),
        (r#"{"origin":"npm"}"#, Npm),
        (r#"{"origin":"self"}"#, SelfManaged),
    ] {
        fs::write(paths.install_origin_file(), metadata).unwrap();
        check_origin(&paths, external, None, expected);
    }
    let _ = fs::remove_dir_all(root);
}

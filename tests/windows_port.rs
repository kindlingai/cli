//! Cross-platform checks for the filesystem helpers the Windows port relies on.

use flate2::Compression;
use flate2::write::GzEncoder;
use kindling::components::{read_component_current_version, repoint_component_current};
use kindling::paths::{InstallMode, KINDLING_BIN, Paths};
use kindling::update::{repoint_current_and_prune, unpack_and_stage_version};
use std::fs;

fn kindling_tarball() -> Vec<u8> {
    let data = b"not a real binary";
    let mut header = tar::Header::new_gnu();
    header.set_size(data.len() as u64);
    header.set_mode(0o755);
    header.set_cksum();
    let mut builder = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
    builder
        .append_data(&mut header, KINDLING_BIN, &data[..])
        .unwrap();
    builder.into_inner().unwrap().finish().unwrap()
}

fn temp_paths(label: &str) -> (std::path::PathBuf, Paths) {
    let root = std::env::temp_dir().join(format!(
        "kindling-windows-port-{label}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (root, paths)
}

#[cfg(windows)]
#[test]
fn clean_windows_profile_can_check_login_without_home() {
    let (root, _) = temp_paths("profile");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_kindling"))
        .args(["auth", "whoami", "--json", "--state-dir"])
        .arg(&root)
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("HOME")
        .env("USERPROFILE", &root)
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&root);
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["logged_in"], false);
}

#[test]
fn current_dir_follows_staged_versions() {
    let (root, paths) = temp_paths("current");
    let tarball = kindling_tarball();
    for version in ["1.0.0", "1.0.1"] {
        unpack_and_stage_version(&paths, version, &tarball).unwrap();
        repoint_current_and_prune(&paths, version).unwrap();
    }
    assert!(paths.current_dir().join(KINDLING_BIN).is_file());
    assert!(
        fs::read_link(paths.current_dir())
            .unwrap()
            .ends_with("1.0.1")
    );
    assert!(paths.versions_dir().join("1.0.0").is_dir());
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn component_current_follows_repoints() {
    let (root, paths) = temp_paths("component");
    for version in ["0.1.0", "0.2.0"] {
        fs::create_dir_all(paths.component_version_dir("tesserax", version)).unwrap();
    }
    for version in ["0.1.0", "0.2.0"] {
        repoint_component_current(&paths, "tesserax", version).unwrap();
    }
    assert_eq!(
        read_component_current_version(&paths, "tesserax").as_deref(),
        Some("0.2.0")
    );
    let _ = fs::remove_dir_all(&root);
}

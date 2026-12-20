use flate2::Compression;
use flate2::write::GzEncoder;
use kindling_commands::uninstall::{HostEnv, Platform};
use kindling_local::paths::{InstallMode, KINDLING_BIN, Paths};
use std::fs;
use std::path::PathBuf;

pub fn kindling_tarball() -> Vec<u8> {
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

pub fn temp_paths(label: &str) -> (std::path::PathBuf, Paths) {
    let root = std::env::temp_dir().join(format!(
        "kindling-windows-port-{label}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (root, paths)
}

pub fn tempfile_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "kindling-windows-host-{tag}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn windows_env() -> HostEnv {
    HostEnv {
        platform: Platform::Windows,
        home: Some(PathBuf::from("home")),
        xdg_data_home: None,
        xdg_config_home: None,
        uid: 1,
        euid: 1,
        effective_user: None,
    }
}

#[cfg(windows)]
pub fn idle_shell() -> std::process::Child {
    use std::process::{Command, Stdio};
    Command::new("cmd.exe")
        .args(["/D", "/Q", "/K"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap()
}

//! Host probes that have a Windows arm. Every case runs on every OS.

use kindling::machine::{detect_backend_from_fs, disk_free_bytes, get_hostname};

#[test]
fn windows_backend_follows_nvidia_smi() {
    let dir = tempfile_dir("backend");
    let smi = dir.join("nvidia-smi.exe");
    std::fs::write(&smi, b"").unwrap();
    assert_eq!(
        detect_backend_from_fs("windows", "x86_64", &dir, &dir, &smi),
        "cuda"
    );
    assert_eq!(
        detect_backend_from_fs("windows", "x86_64", &dir, &dir, &dir.join("missing.exe")),
        "host"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hostname_and_disk_free_are_populated() {
    assert!(!get_hostname().trim().is_empty());
    assert!(disk_free_bytes(&std::env::temp_dir()) > 0);
}

fn tempfile_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "kindling-windows-host-{tag}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

//! Host probes with Windows arms, run on every OS.

use kindling_local::machine::{detect_backend_from_fs, disk_free_bytes, get_hostname};
use kindling_testkit::windows::tempfile_dir;

#[test]
fn backend_follows_smi() {
    let dir = tempfile_dir("backend");
    let smi = dir.join("nvidia-smi.exe");
    std::fs::write(&smi, b"").unwrap();
    let probe = |exe: &str| detect_backend_from_fs("windows", "x86_64", &dir, &dir, &dir.join(exe));
    assert_eq!(probe("nvidia-smi.exe"), "cuda");
    assert_eq!(probe("missing.exe"), "host");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn host_facts_populated() {
    assert!(!get_hostname().trim().is_empty());
    assert!(disk_free_bytes(&std::env::temp_dir()) > 0);
}

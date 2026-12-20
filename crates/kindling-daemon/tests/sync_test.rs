#![cfg(unix)]

use kindling_daemon::sync::probe_live_device_free;
use kindling_testkit::guard::{memory::changing_memory, test_paths};
use std::{fs, path::Path};

#[tokio::test]
async fn sync_reprobes_free() {
    let (state_dir, paths) = test_paths("live-device-free");
    let (free_file, script_path) = changing_memory(&state_dir);
    let second = check_reprobe(&free_file, &script_path, &paths).await;

    // If probing fails, fall back cleanly to the previous reading.
    let fallback =
        probe_live_device_free(Path::new("/nonexistent/tesserax"), &paths, Some(second)).await;
    assert_eq!(fallback, Some(second));
    let _ = fs::remove_dir_all(&state_dir);
}

use kindling_local::paths::Paths;
use kindling_runtime::guard::GIB;
pub async fn check_reprobe(
    free_file: &std::path::Path,
    script_path: &std::path::Path,
    paths: &Paths,
) -> u64 {
    let first = probe_live_device_free(script_path, paths, None)
        .await
        .expect("first live probe");
    assert_eq!(first, (1.6 * GIB as f64).round() as u64);

    // Next sync probe must reflect 23.4 GiB free VRAM.
    fs::write(free_file, "23.4").unwrap();
    let second = probe_live_device_free(script_path, paths, Some(first))
        .await
        .expect("second live probe");
    assert_eq!(second, (23.4 * GIB as f64).round() as u64);
    second
}

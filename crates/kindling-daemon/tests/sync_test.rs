#![cfg(unix)]

use kindling_daemon::sync::probe_live_device_free;
use kindling_testkit::guard::{
    memory::{changing_memory, check_reprobe},
    test_paths,
};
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

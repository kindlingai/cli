use super::*;

#[tokio::test]
async fn live_needs_engine() {
    let (sup, paths, state_dir) = apply_live("0.7.6", live_instance("eeee11110001", "talk")).await;
    check_unsupported(&sup, &paths).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn live_is_admitted() {
    let (sup, paths, state_dir) = apply_live("0.8.0", live_instance("eeee11110002", "talk")).await;
    wait_for_port_file(&paths, "eeee11110002").await;
    check_live_need(&sup).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn live_refuses_mismatch() {
    let mut wrong_workload = live_instance("eeee11110003", "talk");
    wrong_workload.workload = "llm".to_string();
    let clustered = clustered_live();
    for inst in [wrong_workload, clustered] {
        reject_mismatch(inst).await;
    }
}

#[tokio::test]
async fn load_progress_health() {
    let (state_dir, paths) = test_paths("load-progress");
    let (sup, health) = load_warming(&state_dir, &paths).await;
    check_warming(&sup).await;
    keep_progress(&sup, &health).await;
    check_compile(&sup, &health).await;
    check_timings(&sup, &paths, &health).await;
    cleanup(&sup, &state_dir).await;
}

#[cfg(unix)]
#[tokio::test]
async fn precheck_size_enospc() {
    let (state_dir, paths) = test_paths("size-enospc");
    let (wrapper, size_ran) = full_disk(&state_dir);

    known_disk(&paths, &wrapper, &size_ran).await;

    unknown_disk(&paths, wrapper, &size_ran).await;
    let _ = fs::remove_dir_all(&state_dir);
}

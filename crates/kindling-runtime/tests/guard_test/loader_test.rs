use super::*;

#[tokio::test]
async fn loader_v020_env() {
    let (root, paths) = temp_paths("model-loader");
    // Write an HF_TOKEN to verify model-loader NEVER receives it!
    write_atomic(&paths.hf_token_file(), b"hf_super_secret_token\n", true).unwrap();
    let (loader, supervisor) = attach_loader(&paths).await;
    reject_listen(&loader).await;
    let (open_inst, gated_inst, loader_spec) = start_loader(&loader, &paths).await;
    serve_models(&supervisor, open_inst, gated_inst, loader_spec).await;
    check_child_env(&paths);
    remove_model(&paths);
    disable_loader(&supervisor, &loader).await;
    supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn gate_without_child() {
    let (root, paths) = temp_paths("gate-only");
    let (clock, gpu, gate) = test_gate(&paths);
    let (_tx, mut shutdown) = watch::channel(false);
    enable_gate(&gate, &mut shutdown).await;

    gate_rest(&gate, &mut shutdown, &clock).await;

    gate_resume(&gate, &mut shutdown, &clock, &gpu).await;
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn loader_propagates_p2p() {
    let (root, paths) = temp_paths("loader-p2p");
    let loader = test_loader(&paths, "metal");
    start_p2p(&loader).await;
    let started = running_loader(&loader, &paths).await;
    check_p2p(&started);
    check_magnets(&loader);
    loader.stop().await;
    let _ = fs::remove_dir_all(&root);
}

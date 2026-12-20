use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recipes_cli_mock() {
    let (base, state_dir) = standalone_paths("recipes");
    let tesserax = fake_tesserax_bin();
    let (mock_url, seen, server_handle) = start_mock_recipes_http().await;
    check_v2_index(&state_dir, &mock_url, &tesserax);
    show_recipe(&state_dir, &mock_url);
    let _out_dir = fetch_recipe(&base, &state_dir, &mock_url);
    size_recipe(&base, &state_dir, &tesserax);
    check_pinned(&base, &mock_url, &tesserax);
    let paths_hit = seen.lock().unwrap().clone();
    assert!(
        !paths_hit.iter().any(|p| p.ends_with("/index.json")),
        "unexpected v1 index.json request: {paths_hit:?}"
    );
    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn fetch_git_history() {
    let base = temp_state_dir("recipes-git");
    let repo_dir = base.join("repo");
    let state_dir = base.join("state");
    fs::create_dir_all(repo_dir.join("demo")).unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    seed_history(&repo_dir);
    let out_dir = base.join("fetched-history");
    fetch_history(&out_dir, &repo_dir, &state_dir);
    assert!(out_dir.join(".git").is_dir());
    assert!(out_dir.join("model.json").is_file());
    assert!(out_dir.join(".env").is_file());
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn models_cli_commands() {
    let (base, state_dir) = standalone_paths("models-doc");
    let tesserax = fake_tesserax_bin();
    let w_alpha = cache_models(&state_dir);
    list_models(&state_dir);
    pull_model(&base, &state_dir, &tesserax);
    remove_model(&state_dir, &w_alpha);
    manage_token(&state_dir);
    pipe_token(&state_dir);
    check_doctor(&state_dir, &tesserax);
    let _ = fs::remove_dir_all(&base);
}

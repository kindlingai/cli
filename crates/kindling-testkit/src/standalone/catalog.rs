use super::*;
pub fn cache_models(state_dir: &std::path::Path) -> PathBuf {
    // Seed cached weights across weights/ and loader/models/
    let w_alpha = state_dir.join("weights/kindlingai/alpha");
    fs::create_dir_all(&w_alpha).unwrap();
    fs::write(w_alpha.join("shard.bin"), vec![0u8; 4096]).unwrap();

    let l_beta = state_dir.join("loader/models/kindlingai--beta");
    fs::create_dir_all(&l_beta).unwrap();
    fs::write(l_beta.join("shard.bin"), vec![0u8; 2048]).unwrap();
    w_alpha
}

pub fn history_repo(repo_dir: &Path) {
    fs::write(repo_dir.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    let doc: Value = serde_json::from_str(MOCK_INDEX_V2).unwrap();
    fs::create_dir_all(repo_dir.join("demo")).unwrap();
    fs::write(
        repo_dir.join("demo/model.json"),
        doc["models"]["demo"].to_string(),
    )
    .unwrap();
    fs::write(repo_dir.join("demo/.env.example"), "FOO=bar\n").unwrap();
}

pub fn history_git(repo_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new("git")
        .args(args)
        .current_dir(repo_dir)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .unwrap()
}

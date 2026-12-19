use super::*;
pub(crate) use kindling_testkit::standalone::catalog::*;
pub fn seed_history(repo_dir: &Path) {
    history_repo(repo_dir);
    let run_git = |args: &[&str]| crate::assert_success(&history_git(repo_dir, args), "git");
    run_git(&["init", "-b", "main"]);
    run_git(&["add", "."]);
    run_git(&["commit", "-m", "initial recipe"]);
}

pub fn list_models(state_dir: &Path) {
    // `kindling models ls --json`
    let ls_out = run_cli(state_dir, &["models", "ls", "--json", "--state-dir"]);
    assert!(ls_out.status.success());
    let models: Value = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert_eq!(models.as_array().unwrap().len(), 2);
}

pub fn pull_model(base: &Path, state_dir: &Path, tesserax: &Path) {
    // `kindling models pull <recipe.toml>`
    let recipe_file = base.join("pull-recipe.toml");
    fs::write(&recipe_file, sample_recipe("pull-demo")).unwrap();
    let pull_out = Command::new(kindling_bin())
        .args(["models", "pull"])
        .arg(&recipe_file)
        .args(["--state-dir"])
        .arg(state_dir)
        .arg("--tesserax")
        .arg(tesserax)
        .output()
        .unwrap();
    crate::assert_success(&pull_out, "models pull");
}

pub fn remove_model(state_dir: &Path, w_alpha: &Path) {
    // `kindling models rm kindlingai/alpha`
    let rm_out = run_cli(
        state_dir,
        &["models", "rm", "kindlingai/alpha", "--state-dir"],
    );
    assert!(rm_out.status.success());
    assert!(!w_alpha.exists());
}

pub fn manage_token(state_dir: &Path) {
    // `kindling models hf-token set|status|clear`
    let token = "hf_super_secret_token_987";
    let args = ["models", "hf-token", "set", "--token", token, "--state-dir"];
    let set_out = run_cli(state_dir, &args);
    assert!(set_out.status.success());
    let tok_mode = kindling_testkit::assets::mode_of(&state_dir.join("hf_token"));
    assert_eq!(tok_mode, 0o600);

    let st_out = run_cli(
        state_dir,
        &["models", "hf-token", "status", "--json", "--state-dir"],
    );
    assert!(st_out.status.success());
    let st_json: Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(st_json["configured"], true);
    assert!(!String::from_utf8_lossy(&st_out.stdout).contains("987"));

    let clr_out = run_cli(state_dir, &["models", "hf-token", "clear", "--state-dir"]);
    assert!(clr_out.status.success());
    assert!(!state_dir.join("hf_token").exists());
}

pub fn pipe_token(state_dir: &Path) {
    // Without --token, set reads the token from stdin.
    let output = pipe_hf(state_dir, b"hf_stdin_token\n", Stdio::inherit());
    assert!(output.status.success());
    assert_eq!(
        fs::read(state_dir.join("hf_token")).unwrap(),
        b"hf_stdin_token\n"
    );
}

pub fn check_doctor(state_dir: &Path, tesserax: &Path) {
    // `kindling doctor --json` and `kindling hw --json`
    for subcmd in ["doctor", "hw"] {
        let doc_out = Command::new(kindling_bin())
            .args([subcmd, "--json", "--state-dir"])
            .arg(state_dir)
            .arg("--tesserax")
            .arg(tesserax)
            .output()
            .unwrap();
        crate::assert_success(&doc_out, subcmd);
        let doc_json: Value = serde_json::from_slice(&doc_out.stdout).unwrap();
        assert_eq!(doc_json["os"], std::env::consts::OS);
        assert_eq!(doc_json["arch"], std::env::consts::ARCH);
        assert_eq!(doc_json["device"]["backend"], "cuda");
        assert_eq!(doc_json["hf_token_configured"], true);
        assert!(doc_json["components"].is_array());
        assert!(doc_json["install_origin"].is_string());
        assert!(doc_json["daemon"].is_object());
        assert!(doc_json["tips"].is_array());
    }
}

pub fn fetch_recipe(base: &Path, state_dir: &Path, mock_url: &str) -> PathBuf {
    // `kindling recipes fetch demo-rtx-5090 --out <out_dir>`
    let out_dir = base.join("fetched-recipe");
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(&out_dir)
        .args(["--repo", mock_url, "--state-dir"])
        .arg(state_dir)
        .output()
        .unwrap();
    crate::assert_success(&fetch_out, "recipes fetch");
    assert!(out_dir.join("recipe.toml").is_file());
    assert!(out_dir.join(".env").is_file());
    assert!(out_dir.join("README.md").is_file());
    out_dir
}

pub fn fetch_history(out_dir: &Path, repo_dir: &Path, state_dir: &Path) {
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(out_dir)
        .args(["--history", "--repo"])
        .arg(repo_dir)
        .arg("--state-dir")
        .arg(state_dir)
        .output()
        .unwrap();
    crate::assert_success(&fetch_out, "recipes fetch --history");
}

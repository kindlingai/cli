use super::*;

pub fn seed_history(repo_dir: &std::path::Path) {
    fs::write(repo_dir.join("index.json"), mock_index()).unwrap();
    fs::write(
        repo_dir.join("demo/rtx-5090/1x/exlr8/recipe.toml"),
        sample_recipe("demo-model"),
    )
    .unwrap();
    fs::write(
        repo_dir.join("demo/rtx-5090/1x/exlr8/.env.example"),
        "FOO=bar\n",
    )
    .unwrap();

    let run_git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(repo_dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&["init", "-b", "main"]);
    run_git(&["add", "."]);
    run_git(&["commit", "-m", "initial recipe"]);
}

pub fn list_models(state_dir: &std::path::Path) {
    // `kindling models ls --json`
    let ls_out = run_cli(state_dir, &["models", "ls", "--json", "--state-dir"]);
    assert!(ls_out.status.success());
    let models: Value = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert_eq!(models.as_array().unwrap().len(), 2);
}

pub fn pull_model(base: &std::path::Path, state_dir: &std::path::Path, tesserax: &std::path::Path) {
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
    assert!(
        pull_out.status.success(),
        "models pull failed: {}",
        String::from_utf8_lossy(&pull_out.stderr)
    );
}

pub fn remove_model(state_dir: &std::path::Path, w_alpha: &std::path::Path) {
    // `kindling models rm kindlingai/alpha`
    let rm_out = run_cli(
        state_dir,
        &["models", "rm", "kindlingai/alpha", "--state-dir"],
    );
    assert!(rm_out.status.success());
    assert!(!w_alpha.exists());
}

pub fn manage_token(state_dir: &std::path::Path) {
    // `kindling models hf-token set|status|clear`
    let set_out = Command::new(kindling_bin())
        .args([
            "models",
            "hf-token",
            "set",
            "--token",
            "hf_super_secret_token_987",
            "--state-dir",
        ])
        .arg(state_dir)
        .output()
        .unwrap();
    assert!(set_out.status.success());
    let tok_mode = fs::metadata(state_dir.join("hf_token"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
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

pub fn pipe_token(state_dir: &std::path::Path) {
    // Without --token, set reads the token from stdin.
    let mut child = Command::new(kindling_bin())
        .args(["models", "hf-token", "set", "--state-dir"])
        .arg(state_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"hf_stdin_token\n")
        .unwrap();
    assert!(child.wait_with_output().unwrap().status.success());
    assert_eq!(
        fs::read(state_dir.join("hf_token")).unwrap(),
        b"hf_stdin_token\n"
    );
}

pub fn check_doctor(state_dir: &std::path::Path, tesserax: &std::path::Path) {
    // `kindling doctor --json` and `kindling hw --json`
    for subcmd in ["doctor", "hw"] {
        let doc_out = Command::new(kindling_bin())
            .args([subcmd, "--json", "--state-dir"])
            .arg(state_dir)
            .arg("--tesserax")
            .arg(tesserax)
            .output()
            .unwrap();
        assert!(
            doc_out.status.success(),
            "{subcmd} --json failed: {}",
            String::from_utf8_lossy(&doc_out.stderr)
        );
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

pub fn fetch_recipe(
    base: &std::path::Path,
    state_dir: &std::path::Path,
    mock_url: &str,
) -> PathBuf {
    // `kindling recipes fetch demo-rtx-5090 --out <out_dir>`
    let out_dir = base.join("fetched-recipe");
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(&out_dir)
        .args(["--repo", mock_url, "--state-dir"])
        .arg(state_dir)
        .output()
        .unwrap();
    assert!(
        fetch_out.status.success(),
        "recipes fetch failed: {}",
        String::from_utf8_lossy(&fetch_out.stderr)
    );
    assert!(out_dir.join("recipe.toml").is_file());
    assert!(out_dir.join(".env").is_file());
    assert!(out_dir.join("README.md").is_file());
    out_dir
}

pub fn fetch_history(
    out_dir: &std::path::Path,
    repo_dir: &std::path::Path,
    state_dir: &std::path::Path,
) {
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(out_dir)
        .args(["--history", "--repo"])
        .arg(repo_dir)
        .arg("--state-dir")
        .arg(state_dir)
        .output()
        .unwrap();
    assert!(
        fetch_out.status.success(),
        "recipes fetch --history failed: {}",
        String::from_utf8_lossy(&fetch_out.stderr)
    );
}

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

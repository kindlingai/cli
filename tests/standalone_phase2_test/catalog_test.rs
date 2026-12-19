use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recipes_cli_mock() {
    let base = temp_state_dir("recipes");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let tesserax = fake_tesserax_bin();
    let (mock_url, server_handle) = start_mock_recipes_http().await;

    // 1. `kindling recipes list --backend cuda --hardware geforce --json`
    let list_out = Command::new(kindling_bin())
        .args([
            "recipes",
            "list",
            "--repo",
            &mock_url,
            "--backend",
            "cuda",
            "--hardware",
            "geforce",
            "--json",
            "--state-dir",
        ])
        .arg(&state_dir)
        .env("KINDLING_TESSERAX_BIN", &tesserax)
        .env("FAKE_VERSION", "0.8.3")
        .output()
        .unwrap();
    assert!(
        list_out.status.success(),
        "recipes list failed: {}",
        String::from_utf8_lossy(&list_out.stderr)
    );
    // The default fake engine is too old for v2.
    let listed: Value = serde_json::from_slice(&list_out.stdout).unwrap();
    let arr = listed.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "demo-rtx-5090");

    // index.v2.json is fetched and cached like index.json.
    let list_v2 = Command::new(kindling_bin())
        .args([
            "recipes",
            "list",
            "--repo",
            &mock_url,
            "--json",
            "--state-dir",
        ])
        .arg(&state_dir)
        .env("KINDLING_TESSERAX_BIN", &tesserax)
        .env("FAKE_VERSION", "0.8.5")
        .output()
        .unwrap();
    let listed: Value = serde_json::from_slice(&list_v2.stdout).unwrap();
    let ids: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    // The engine cannot read this repo, so no v2 row.
    assert_eq!(ids, ["demo-rtx-5090", "demo-mac-m4"]);
    let cache = fs::read_dir(state_dir.join("cache/recipes")).unwrap();
    let names: Vec<String> = cache
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into())
        .collect();
    assert!(
        names.iter().any(|n| n.ends_with("-index.v2.json")),
        "{names:?}"
    );

    // Cache file should be populated under <state>/cache/recipes/
    assert!(
        fs::read_dir(state_dir.join("cache/recipes"))
            .unwrap()
            .next()
            .is_some()
    );

    // 2. `kindling recipes show demo-rtx-5090 --json`
    let show_out = Command::new(kindling_bin())
        .args([
            "recipes",
            "show",
            "demo-rtx-5090",
            "--repo",
            &mock_url,
            "--json",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(show_out.status.success());
    let shown: Value = serde_json::from_slice(&show_out.stdout).unwrap();
    assert_eq!(shown["entry"]["id"], "demo-rtx-5090");
    assert!(
        shown["recipe_toml"]
            .as_str()
            .unwrap()
            .contains("kindlingai/demo-model@")
    );

    // 3. `kindling recipes fetch demo-rtx-5090 --out <out_dir>`
    let out_dir = base.join("fetched-recipe");
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(&out_dir)
        .args(["--repo", &mock_url, "--state-dir"])
        .arg(&state_dir)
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

    // 4. `kindling recipes check <out_dir>`
    let check_out = Command::new(kindling_bin())
        .args(["recipes", "check"])
        .arg(&out_dir)
        .output()
        .unwrap();
    assert!(check_out.status.success());
    assert!(String::from_utf8_lossy(&check_out.stdout).contains("ok (1 repo)"));

    // 5. `kindling recipes size <out_dir> --json --tesserax <fake>`
    let size_out = Command::new(kindling_bin())
        .args(["recipes", "size"])
        .arg(&out_dir)
        .args(["--json", "--state-dir"])
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .output()
        .unwrap();
    assert!(
        size_out.status.success(),
        "recipes size failed: {}",
        String::from_utf8_lossy(&size_out.stderr)
    );
    let size_json: Value = serde_json::from_slice(&size_out.stdout).unwrap();
    assert_eq!(size_json["fits"], true);
    assert_eq!(size_json["device_backend"], "cuda");

    // A pinned Hugging Face ref never fetches index.v2.json.
    let pinned_state = base.join("pinned-state");
    let pinned = "kindlingai/demo-model@0123456789abcdef0123456789abcdef01234567";
    let run_out = Command::new(kindling_bin())
        .args(["run", pinned, "hi", "--repo", &mock_url, "--state-dir"])
        .arg(&pinned_state)
        .env("KINDLING_TESSERAX_BIN", &tesserax)
        .env("FAKE_VERSION", "0.8.5")
        .output()
        .unwrap();
    assert!(
        run_out.status.success(),
        "{}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let cached = fs::read_dir(pinned_state.join("cache/recipes"))
        .into_iter()
        .flatten();
    let names: Vec<_> = cached.flatten().map(|e| e.file_name()).collect();
    assert!(
        !names
            .iter()
            .any(|n| n.to_string_lossy().ends_with("index.v2.json"))
    );

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn fetch_git_history() {
    let base = temp_state_dir("recipes-git");
    let repo_dir = base.join("repo");
    let state_dir = base.join("state");
    fs::create_dir_all(repo_dir.join("demo/rtx-5090/1x/exlr8")).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    fs::write(repo_dir.join("index.json"), MOCK_INDEX_JSON).unwrap();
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
            .current_dir(&repo_dir)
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

    let out_dir = base.join("fetched-history");
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(&out_dir)
        .args(["--history", "--repo"])
        .arg(&repo_dir)
        .arg("--state-dir")
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        fetch_out.status.success(),
        "recipes fetch --history failed: {}",
        String::from_utf8_lossy(&fetch_out.stderr)
    );
    assert!(out_dir.join(".git").is_dir());
    assert!(out_dir.join("recipe.toml").is_file());
    assert!(out_dir.join(".env").is_file());

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn models_cli_commands() {
    let base = temp_state_dir("models-doc");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let tesserax = fake_tesserax_bin();

    // Seed cached weights across weights/ and loader/models/
    let w_alpha = state_dir.join("weights/kindlingai/alpha");
    fs::create_dir_all(&w_alpha).unwrap();
    fs::write(w_alpha.join("shard.bin"), vec![0u8; 4096]).unwrap();

    let l_beta = state_dir.join("loader/models/kindlingai--beta");
    fs::create_dir_all(&l_beta).unwrap();
    fs::write(l_beta.join("shard.bin"), vec![0u8; 2048]).unwrap();

    // 1. `kindling models ls --json`
    let ls_out = Command::new(kindling_bin())
        .args(["models", "ls", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(ls_out.status.success());
    let models: Value = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert_eq!(models.as_array().unwrap().len(), 2);

    // 2. `kindling models pull <recipe.toml>`
    let recipe_file = base.join("pull-recipe.toml");
    fs::write(&recipe_file, sample_recipe("pull-demo")).unwrap();
    let pull_out = Command::new(kindling_bin())
        .args(["models", "pull"])
        .arg(&recipe_file)
        .args(["--state-dir"])
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .output()
        .unwrap();
    assert!(
        pull_out.status.success(),
        "models pull failed: {}",
        String::from_utf8_lossy(&pull_out.stderr)
    );

    // 3. `kindling models rm kindlingai/alpha`
    let rm_out = Command::new(kindling_bin())
        .args(["models", "rm", "kindlingai/alpha", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(rm_out.status.success());
    assert!(!w_alpha.exists());

    // 4. `kindling models hf-token set|status|clear`
    let set_out = Command::new(kindling_bin())
        .args([
            "models",
            "hf-token",
            "set",
            "--token",
            "hf_super_secret_token_987",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(set_out.status.success());
    let tok_mode = fs::metadata(state_dir.join("hf_token"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(tok_mode, 0o600);

    let st_out = Command::new(kindling_bin())
        .args(["models", "hf-token", "status", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(st_out.status.success());
    let st_json: Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(st_json["configured"], true);
    assert!(!String::from_utf8_lossy(&st_out.stdout).contains("987"));

    let clr_out = Command::new(kindling_bin())
        .args(["models", "hf-token", "clear", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(clr_out.status.success());
    assert!(!state_dir.join("hf_token").exists());

    // Without --token, set reads the token from stdin.
    let mut child = Command::new(kindling_bin())
        .args(["models", "hf-token", "set", "--state-dir"])
        .arg(&state_dir)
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

    // 5. `kindling doctor --json` and `kindling hw --json`
    for subcmd in ["doctor", "hw"] {
        let doc_out = Command::new(kindling_bin())
            .args([subcmd, "--json", "--state-dir"])
            .arg(&state_dir)
            .arg("--tesserax")
            .arg(&tesserax)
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

    let _ = fs::remove_dir_all(&base);
}

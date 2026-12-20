use super::*;

#[test]
fn validates_v2_inputs() {
    for bad in [
        "../escape",
        "a/b",
        ".hidden",
        "a..b",
        "",
        "demo.",
        "CON",
        "nul",
        "com1",
        "LPT9.txt",
    ] {
        assert!(!is_safe_id(bad), "{bad}");
    }
    for bad_ref in [
        "",
        "../escape",
        "a/b",
        "a\\b",
        ".hidden",
        "a\0b",
        "C:foo",
        "foo.",
        "foo ",
        "CON",
        "NUL.txt",
        "COM0",
        "COM¹",
        "LPT².txt",
        "LPT³",
        "CON .txt",
    ] {
        assert!(!is_safe_ref(bad_ref), "{bad_ref}");
    }
    assert!(is_safe_ref("main"));

    let base = kindling_testkit::temp_state_dir("v2-val");
    let hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
    let model = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "dual"},
        "base": {"min_tesserax": ">=0.8.5", "weights": {"hf": hf}, "serve": {"task": "generate"}},
        "variants": [
            {"name": "old", "status": "retired", "min_tesserax": ">=0.8.4"},
            {"name": "fast", "min_tesserax": ">=0.8.6"},
            {"name": "new", "min_tesserax": ">=0.9.0"}
        ]
    });
    assert!(check_v2_version("dual", &model, "0.8.6", None).is_ok());
    assert!(check_v2_version("dual", &model, "0.8.6", Some("new")).is_err());
    assert!(check_v2_version("dual", &model, "0.8.5", None).is_err());
    let (base_floor, var_floors) = v2_min_tesserax_floors(&model);
    assert_eq!(base_floor, "0.8.5");
    assert_eq!(var_floors.get("fast").map(String::as_str), Some("0.8.6"));
    assert_eq!(var_floors.get("new").map(String::as_str), Some("0.9.0"));

    // Bare and v-prefixed gates work. Bad comparators fail.
    let bare = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "bare"},
        "base": {"min_tesserax": "v0.8.7", "weights": {"hf": hf}, "serve": {"task": "generate"}},
        "variants": [{"name": "v1", "min_tesserax": "0.8.9"}]
    });
    assert!(check_v2_version("bare", &bare, "0.8.8", None).is_err());
    assert!(check_v2_version("bare", &bare, "0.8.9", None).is_ok());
    let malformed = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "bad"},
        "base": {"min_tesserax": ">0.8.5", "weights": {"hf": hf}},
        "variants": [{"name": "v1"}]
    });
    assert!(check_v2_version("bad", &malformed, "0.9.0", None).is_err());

    let v2 = base.join("v2");
    fs::create_dir_all(&v2).unwrap();
    fs::write(v2.join("model.json"), model.to_string()).unwrap();
    assert!(is_v2_target(v2.to_str().unwrap()));
    assert!(check_recipe_path(&v2).is_ok());

    let bad_scoped = serde_json::json!({
        "schema": "2.0.0", "kind": "overlays",
        "overlays": {"cuda": {"scoped": [{"serve": {"evil_key": true}}]}}
    });
    fs::write(v2.join("overlays.json"), bad_scoped.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_err());
    let bad_unscoped = serde_json::json!({
        "schema": "2.0.0", "kind": "overlays",
        "overlays": {"cuda": {"weights": {"path": "/etc/passwd"}}}
    });
    fs::write(v2.join("overlays.json"), bad_unscoped.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_err());
    fs::remove_file(v2.join("overlays.json")).unwrap();

    let bad_comp = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "dual"},
        "base": {"weights": {"hf": hf}},
        "variants": [{"name": "v1"}],
        "components": [{"name": "vision", "ladder": [{"config": {"../escape": {}}}]}]
    });
    fs::write(v2.join("model.json"), bad_comp.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_err());

    let speech = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "tts-demo"},
        "base": {"weights": {"hf": hf, "extra": {"codec_path": hf}}, "serve": {"task": "speech"}},
        "variants": [{"name": "bf16"}]
    });
    fs::write(v2.join("model.json"), speech.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_ok());

    let hf2 = "kindlingai/demo@fedcba9876543210fedcba9876543210fedcba98";
    let req_comp = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "ple-demo"},
        "base": {"serve": {"task": "generate"}},
        "variants": [{"name": "k4"}],
        "components": [{
            "name": "ple_v2", "required": true, "for": {"variant": ["k4"]},
            "ladder": [
                {"name": "bf16", "weights": {"hf": hf}},
                {"name": "nf4", "weights": {"hf": hf2}}
            ]
        }]
    });
    fs::write(v2.join("model.json"), req_comp.to_string()).unwrap();
    let checked = check_recipe_path(&v2).unwrap();
    assert_eq!(checked.pinned_repos.len(), 2);

    let many: Vec<_> = (0..8)
        .map(|i| {
            serde_json::json!({
                "name": format!("c{i}"), "required": true,
                "ladder": [
                    {"name": "a", "weights": {"hf": hf}},
                    {"name": "b", "weights": {"hf": hf2}}
                ]
            })
        })
        .collect();
    let huge = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "huge-demo"},
        "base": {"serve": {"task": "generate"}},
        "variants": [{"name": "k4"}],
        "components": many
    });
    fs::write(v2.join("model.json"), huge.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_err());
    let _ = fs::remove_dir_all(&base);
}

#[cfg(unix)]
#[tokio::test]
async fn git_fetch_rejects_links() {
    use kindling_testkit::assets::binary_paths;
    use kindling_testkit::commands::recipes::MOCK_INDEX_V2;
    use std::os::unix::fs::symlink;

    let (base, paths) = binary_paths("git-links");
    let outside = base.join("outside");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("secret"), "x").unwrap();

    let env_dir = base.join("env-link");
    fs::create_dir_all(&env_dir).unwrap();
    symlink(outside.join("secret"), env_dir.join(".env.example")).unwrap();
    assert!(copy_env_example(&env_dir).is_err());
    fs::remove_file(env_dir.join(".env.example")).unwrap();
    fs::write(env_dir.join(".env.example"), "A=1\n").unwrap();
    symlink(outside.join("secret"), env_dir.join(".env")).unwrap();
    assert!(copy_env_example(&env_dir).is_err());

    let git_repo = base.join("git-link-repo");
    fs::create_dir_all(git_repo.join("demo")).unwrap();
    fs::write(git_repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    fs::write(git_repo.join("demo/model.json"), "{}").unwrap();
    symlink(outside.join("secret"), git_repo.join("demo/.env.example")).unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "t@example.com"],
        vec!["config", "user.name", "t"],
        vec!["add", "."],
        vec!["commit", "-q", "-m", "init"],
    ] {
        run_git(&args, Some(&git_repo)).unwrap();
    }
    let git_str = git_repo.to_str().unwrap();
    let dash_err = fetch_index_v2(&paths, Some(git_str), Some("--not-a-ref"))
        .await
        .unwrap_err()
        .to_string();
    assert!(dash_err.contains("invalid git ref"), "{dash_err}");
    let blocked = base.join("not-a-dir");
    fs::write(&blocked, "x").unwrap();
    assert!(first_writable_dir(&[blocked.join("a"), blocked.join("b")]).is_none());
    let blocked_paths = Paths::with_root(blocked, kindling_local::paths::InstallMode::User);
    assert_ne!(
        writable_cache_dir(&blocked_paths),
        Some(std::env::temp_dir().join("kindling-recipes-cache"))
    );
    for hist in [false, true] {
        let out = base.join(format!("git-link-out-{hist}"));
        assert!(
            fetch_recipe_folder(&paths, "demo", Some(out.clone()), hist, Some(git_str), None)
                .await
                .is_err()
        );
        assert!(!out.exists());
    }
    let _ = fs::remove_dir_all(&base);
}

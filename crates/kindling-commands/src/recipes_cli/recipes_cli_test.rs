use super::*;
use kindling_testkit::assets::binary_paths;
use kindling_testkit::commands::recipes::{MOCK_INDEX_V2, mock_server, mock_unsafe_server};

#[tokio::test]
async fn recipes_v2_mock() {
    let (base, paths) = binary_paths("mock-http");
    let (url, seen, server_handle) = mock_server().await;

    let index = fetch_index_v2(&paths, Some(&url), Some("main"))
        .await
        .unwrap();
    assert_eq!(index.models.len(), 2);

    let active = list_v2(&index, &ListFilters::default());
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].id, "demo");
    assert_eq!(active[0].schema, 2);
    assert_eq!(active[0].variants, vec!["bit400", "bit300"]);
    assert_eq!(
        list_v2(
            &index,
            &ListFilters {
                include_retired: true,
                ..Default::default()
            }
        )
        .len(),
        2
    );
    assert_eq!(
        list_v2(
            &index,
            &ListFilters {
                model: Some("demo".into()),
                ..Default::default()
            }
        )[0]
        .id,
        "demo"
    );

    let (id, doc) = find_v2_model(&index, "demo").unwrap();
    assert_eq!(
        (id, doc["model"]["title"].as_str()),
        ("demo", Some("Demo Model"))
    );
    assert!(
        find_v2_model(&index, "dem")
            .unwrap_err()
            .to_string()
            .contains("demo")
    );

    let out_dir = base.join("fetched");
    let fetched = fetch_recipe_folder(
        &paths,
        "demo",
        Some(out_dir.clone()),
        false,
        Some(url.as_str()),
        Some("main"),
    )
    .await
    .unwrap();
    assert_eq!((fetched.id.as_str(), fetched.copied_env), ("demo", true));
    for name in ["model.json", ".env", "README.md"] {
        assert!(out_dir.join(name).is_file(), "{name}");
    }
    let dir_str = out_dir.display().to_string();
    assert!(is_v2_target(&dir_str));
    let local_v2 = v2_target(&paths, &dir_str, (None, None, None), "0.8.5")
        .await
        .unwrap();
    assert_eq!(local_v2.served_name.as_deref(), Some("demo"));
    assert!(Path::new(&local_v2.recipe).join("model.json").is_file());

    let git = "git+https://example.com/r#main:tiny";
    assert!(is_v2_target(git) && !is_bare_id(git));
    let got = v2_target(&paths, git, (None, None, None), "0.8.5")
        .await
        .unwrap();
    assert!(got.recipe == git && got.served_name.is_none());
    for (repo, git_ref) in [(Some("a/b"), None), (None, Some("main"))] {
        let err = v2_target(&paths, git, (None, repo, git_ref), "0.8.5").await;
        assert!(err.unwrap_err().to_string().contains("drop --repo"));
    }

    // Local file and pinned HF targets resolve without index.json.
    let local = base.join("local.toml");
    let hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
    fs::write(
        &local,
        format!("name = \"local-demo\"\n[weights]\nhf = \"{hf}\"\n[serve]\ntask = \"generate\"\n"),
    )
    .unwrap();
    assert_eq!(
        resolve_recipe_target(&local.display().to_string(), None)
            .unwrap()
            .model_name,
        "local-demo"
    );
    assert!(check_recipe_path(&local).is_ok());
    assert_eq!(resolve_recipe_target(hf, None).unwrap().model_name, "demo");
    assert!(resolve_recipe_target("demo", None).is_err());

    let paths_hit = seen.lock().unwrap().clone();
    assert!(paths_hit.iter().any(|p| p.ends_with("/index.v2.json")));
    assert!(!paths_hit.iter().any(|p| p.ends_with("/index.json")));

    // Remote staging is unique, private, and cleaned on drop.
    let staged_a = v2_target(&paths, "demo", (None, Some(url.as_str()), None), "0.8.5")
        .await
        .unwrap();
    let staged_b = v2_target(&paths, "demo", (None, Some(url.as_str()), None), "0.8.5")
        .await
        .unwrap();
    assert_ne!(staged_a.recipe, staged_b.recipe);
    let staged_path = PathBuf::from(&staged_a.recipe);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(staged_path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);
    }
    drop(staged_a);
    assert!(!staged_path.exists());
    drop(staged_b);

    // Remote staging rejects unsafe model and overlay documents.
    let (bad_url, bad_srv) = mock_unsafe_server().await;
    assert!(
        v2_target(&paths, "evil-model", (None, Some(&bad_url), None), "0.8.5")
            .await
            .is_err()
    );
    assert!(
        v2_target(&paths, "evil-ov", (None, Some(&bad_url), None), "0.8.5")
            .await
            .is_err()
    );
    let has_ov = fs::read_dir(paths.recipes_cache_dir())
        .unwrap()
        .flatten()
        .any(|e| {
            e.file_name()
                .to_string_lossy()
                .ends_with("-overlays.v2.json")
        });
    assert!(has_ov);
    bad_srv.abort();

    // Non-git local dir copies, rejects --history/--ref, and blocks overlap.
    let plain = base.join("plain-repo");
    fs::create_dir_all(plain.join("demo")).unwrap();
    fs::write(plain.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    fs::write(
        plain.join("demo/model.json"),
        fs::read_to_string(out_dir.join("model.json")).unwrap(),
    )
    .unwrap();
    let plain_str = plain.to_str().unwrap();
    let plain_out = base.join("plain-fetched");
    let plain_res = fetch_recipe_folder(
        &paths,
        "demo",
        Some(plain_out.clone()),
        false,
        Some(plain_str),
        None,
    )
    .await
    .unwrap();
    assert_eq!(plain_res.id, "demo");
    assert!(plain_out.join("model.json").is_file());
    assert!(
        fetch_recipe_folder(
            &paths,
            "demo",
            Some(base.join("plain-hist")),
            true,
            Some(plain_str),
            None
        )
        .await
        .is_err()
    );
    let ref_err = fetch_index_v2(&paths, Some(plain_str), Some("v1"))
        .await
        .unwrap_err()
        .to_string();
    assert!(ref_err.contains("requires a git repository"), "{ref_err}");
    for bad_dest in [plain.join("demo/new-sub/deep"), plain.clone()] {
        assert!(
            fetch_recipe_folder(&paths, "demo", Some(bad_dest), false, Some(plain_str), None)
                .await
                .is_err()
        );
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let outside = base.join("outside");
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("model.json"), "{}").unwrap();
        let link_repo = base.join("link-repo");
        fs::create_dir_all(&link_repo).unwrap();
        fs::write(link_repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
        symlink(&outside, link_repo.join("demo")).unwrap();
        assert!(
            fetch_recipe_folder(
                &paths,
                "demo",
                Some(base.join("link-out")),
                false,
                Some(link_repo.to_str().unwrap()),
                None
            )
            .await
            .is_err()
        );
        let dest_link = base.join("dest-link");
        symlink(&outside, &dest_link).unwrap();
        for bad_dest in [dest_link.clone(), dest_link.join("child")] {
            assert!(
                fetch_recipe_folder(&paths, "demo", Some(bad_dest), false, Some(plain_str), None)
                    .await
                    .is_err()
            );
        }
    }

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn v2_checks_and_ids() {
    let base = kindling_testkit::temp_state_dir("v2-checks");
    for bad in [
        "./missing.toml",
        "foo/bar.toml",
        "missing.toml",
        "model.json",
        "../up",
    ] {
        assert!(!is_bare_id(bad), "{bad}");
    }
    assert!(is_bare_id("demo-model") && supports_chat("llm") && !supports_chat("embed"));

    let stray = base.join("stray");
    fs::create_dir_all(&stray).unwrap();
    assert!(!is_local_recipe(&stray));

    // Dual directory prefers recipe.toml, matching tessera open_local.
    let dual = base.join("dual");
    fs::create_dir_all(&dual).unwrap();
    let hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
    fs::write(
        dual.join("model.json"),
        serde_json::json!({
            "schema": "2.0.0", "kind": "model", "model": {"id": "dual"},
            "base": {"weights": {"hf": hf}, "serve": {"task": "generate"}},
            "variants": [{"name": "v1"}]
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        dual.join("recipe.toml"),
        format!("name = \"dual\"\n[weights]\nhf = \"{hf}\"\n[serve]\ntask = \"generate\"\n"),
    )
    .unwrap();
    assert!(!is_v2_target(dual.to_str().unwrap()));
    assert!(check_recipe_path(&dual).is_ok());

    let pick: V2Pick = serde_json::from_value(serde_json::json!({
        "schema": "2.0.0", "name": "bad", "class": "cuda-128g", "ram_step": 128,
        "options": [], "notes": [],
        "chosen": {
            "variant": "v1", "need_bytes": 1024,
            "recipe": {"name": "bad", "weights": {"hf": hf}, "serve": {"evil_key": true}}
        }
    }))
    .unwrap();
    let bad_target = V2Target {
        recipe: "bad".into(),
        served_name: Some("bad".into()),
        min_tesserax: "0.8.4".into(),
        variant_min_tesserax: BTreeMap::new(),
        _staged: None,
    };
    let mut knobs = InstanceKnobs::default();
    assert!(finalize_v2_pick("bad", &bad_target, &pick, &mut knobs).is_err());

    // The resolved recipe names a git address.
    let git = V2Target {
        served_name: None,
        ..bad_target
    };
    let mut named = pick.clone();
    for (serve, want) in [
        (serde_json::json!({}), "tiny"),
        (serde_json::json!({"served_model_name": "pretty"}), "pretty"),
    ] {
        named.chosen.as_mut().unwrap().recipe =
            Some(serde_json::json!({"name": "tiny", "weights": {"hf": hf}, "serve": serve}));
        let (resolved, _) = finalize_v2_pick("git+x", &git, &named, &mut knobs).unwrap();
        assert_eq!(resolved.model_name, want);
        // Engines from 0.8.20 stage JSON, older ones TOML.
        let json = resolved.recipe_json.as_deref().unwrap();
        assert_eq!(resolved.pick(None, "0.8.20").0, json);
        assert_eq!(resolved.pick(None, "0.8.19").0, resolved.recipe_toml);
    }
    let one = base.join("one.json");
    let recipe = named.chosen.as_ref().unwrap().recipe.as_ref().unwrap();
    fs::write(&one, v2_recipe_json(recipe, "default").unwrap()).unwrap();
    assert!(check_recipe_path(&one).is_ok());
    let resolved = resolve_recipe_target(one.to_str().unwrap(), None).unwrap();
    let staged = temp_recipe_dir(resolved.pick(None, "0.8.20").0).unwrap();
    assert!(staged.path().join("model.json").is_file());

    // temp_recipe_dir cleans up automatically when dropped (RAII, no leak).
    let tmp = temp_recipe_dir("name = \"raii\"\n").unwrap();
    let tmp_path = tmp.path().to_path_buf();
    assert!(tmp_path.join("recipe.toml").is_file());
    drop(tmp);
    assert!(!tmp_path.exists());

    let _ = fs::remove_dir_all(&base);
}

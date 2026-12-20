use super::*;
use kindling_testkit::assets::binary_paths;
use kindling_testkit::commands::recipes::mock_server;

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

    let all = list_v2(
        &index,
        &ListFilters {
            include_retired: true,
            ..Default::default()
        },
    );
    assert_eq!(all.len(), 2);

    let filtered = list_v2(
        &index,
        &ListFilters {
            model: Some("demo".into()),
            ..Default::default()
        },
    );
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, "demo");

    let (id, doc) = find_v2_model(&index, "demo").unwrap();
    assert_eq!(id, "demo");
    assert_eq!(doc["model"]["title"].as_str(), Some("Demo Model"));
    let err = find_v2_model(&index, "dem").unwrap_err().to_string();
    assert!(err.contains("demo"), "{err}");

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
    assert_eq!(fetched.id, "demo");
    assert!(fetched.copied_env);
    for name in ["model.json", ".env", "README.md"] {
        assert!(out_dir.join(name).is_file(), "{name}");
    }
    // Fetched v2 directory resolves directly without index.v2.json.
    let dir_str = out_dir.display().to_string();
    assert!(is_v2_target(&dir_str));
    let local_v2 = v2_target(&paths, &dir_str, (None, None, None), "0.8.5")
        .await
        .unwrap();
    assert_eq!(local_v2.served_name, "demo");
    assert!(Path::new(&local_v2.recipe).join("model.json").is_file());

    // Local file and pinned HF targets resolve without index.json.
    let local = base.join("local.toml");
    fs::write(
        &local,
        "name = \"local-demo\"\n\n[weights]\nhf = \"kindlingai/demo@0123456789abcdef0123456789abcdef01234567\"\n\n[serve]\ntask = \"generate\"\n",
    )
    .unwrap();
    assert_eq!(
        resolve_recipe_target(&local.display().to_string(), None)
            .unwrap()
            .model_name,
        "local-demo"
    );
    assert!(check_recipe_path(&local).is_ok());
    let pinned = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        resolve_recipe_target(pinned, None).unwrap().model_name,
        "demo"
    );
    assert!(resolve_recipe_target("demo", None).is_err());

    // Never requests v1 index.json.
    let paths_hit = seen.lock().unwrap().clone();
    assert!(
        paths_hit.iter().any(|p| p.ends_with("/index.v2.json")),
        "{paths_hit:?}"
    );
    assert!(
        !paths_hit.iter().any(|p| p.ends_with("/index.json")),
        "{paths_hit:?}"
    );

    // Custom HTTP --repo stages a local v2 recipe folder.
    let http_v2 = v2_target(&paths, "demo", (None, Some(url.as_str()), None), "0.8.5")
        .await
        .unwrap();
    assert!(Path::new(&http_v2.recipe).join("model.json").is_file());

    // Path traversal IDs are rejected before touching disk.
    for bad in ["../escape", "a/b", ".hidden", "a..b", ""] {
        assert!(
            fetch_recipe_folder(&paths, bad, None, false, Some(url.as_str()), Some("main"))
                .await
                .is_err(),
            "{bad}"
        );
    }

    // Non-git local directory copies cleanly and rejects --history.
    let plain = base.join("plain-repo");
    fs::create_dir_all(plain.join("demo")).unwrap();
    fs::write(
        plain.join("index.v2.json"),
        kindling_testkit::standalone::MOCK_INDEX_V2,
    )
    .unwrap();
    fs::write(
        plain.join("demo/model.json"),
        fs::read_to_string(out_dir.join("model.json")).unwrap(),
    )
    .unwrap();
    let plain_out = base.join("plain-fetched");
    let plain_res = fetch_recipe_folder(
        &paths,
        "demo",
        Some(plain_out.clone()),
        false,
        Some(plain.to_str().unwrap()),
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
            Some(plain.to_str().unwrap()),
            None,
        )
        .await
        .is_err()
    );

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn v2_checks_and_ids() {
    let base = kindling_testkit::temp_state_dir("v2-checks");
    // Path-like typos and file extensions are never bare IDs.
    for bad in [
        "./missing.toml",
        "foo/bar.toml",
        "missing.toml",
        "model.json",
        "../up",
    ] {
        assert!(!is_bare_id(bad), "{bad}");
    }
    assert!(is_bare_id("demo-model"));
    assert!(supports_chat("llm"));
    assert!(!supports_chat("embed"));

    // Unrelated dir without model.json or recipe.toml does not hijack lookup.
    let stray = base.join("stray");
    fs::create_dir_all(&stray).unwrap();
    assert!(!is_local_recipe(&stray));

    // Dual directory with both files is treated as v2.
    let dual = base.join("dual");
    fs::create_dir_all(&dual).unwrap();
    let hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
    let model = serde_json::json!({
        "schema": "2.0.0",
        "kind": "model",
        "model": {"id": "dual"},
        "base": {"min_tesserax": ">=0.8.5", "weights": {"hf": hf}, "serve": {"task": "generate"}},
        "variants": [
            {"name": "fast", "min_tesserax": ">=0.8.6"},
            {"name": "new", "min_tesserax": ">=0.9.0"}
        ]
    });
    fs::write(dual.join("model.json"), model.to_string()).unwrap();
    fs::write(dual.join("recipe.toml"), "name = \"dual\"\n").unwrap();
    assert!(is_v2_target(dual.to_str().unwrap()));
    assert!(check_recipe_path(&dual).is_ok());

    // Per-variant min_tesserax gates both explicit and auto-pick.
    assert!(check_v2_version("dual", &model, "0.8.6", None).is_ok());
    assert!(check_v2_version("dual", &model, "0.8.6", Some("new")).is_err());
    assert!(check_v2_version("dual", &model, "0.8.5", None).is_err());

    // Invalid v2 serve keys fail check and finalize_v2_pick.
    let bad_dir = base.join("bad-v2");
    fs::create_dir_all(&bad_dir).unwrap();
    let bad_model = serde_json::json!({
        "schema": "2.0.0",
        "kind": "model",
        "model": {"id": "bad"},
        "base": {"weights": {"hf": hf}},
        "variants": [{"name": "v1", "serve": {"evil_key": true}}]
    });
    fs::write(bad_dir.join("model.json"), bad_model.to_string()).unwrap();
    assert!(check_recipe_path(&bad_dir).is_err());

    let pick: V2Pick = serde_json::from_value(serde_json::json!({
        "schema": "2.0.0", "name": "bad", "class": "cuda-128g", "ram_step": 128,
        "options": [], "notes": [],
        "chosen": {
            "variant": "v1", "need_bytes": 1024,
            "recipe": {"name": "bad", "weights": {"hf": hf}, "serve": {"evil_key": true}}
        }
    }))
    .unwrap();
    let mut knobs = InstanceKnobs::default();
    assert!(finalize_v2_pick("bad", "bad".into(), &pick, &mut knobs).is_err());
    let _ = fs::remove_dir_all(&base);
}

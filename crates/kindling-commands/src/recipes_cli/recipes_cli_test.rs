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
    let local_v2 = v2_target(&paths, &dir_str, None, None, "0.8.5")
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

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

use super::*;
use kindling_testkit::assets::binary_paths;
use kindling_testkit::commands::recipes::mock_server;
#[tokio::test]
async fn recipes_against_mock() {
    let (base, paths) = binary_paths("mock-http");
    let (url, server_handle) = mock_server().await;

    let index = fetch_index(&paths, Some(&url), Some("main")).await.unwrap();
    assert_eq!(index.recipes.len(), 3);
    let filtered = filter_recipes(&index, &ListFilters::default());
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].id, "demo-rtx-5090");
    let by_hw = ListFilters {
        hardware: Some("geforce".into()),
        backend: Some("cuda".into()),
        model: Some("demo".into()),
        ..Default::default()
    };
    assert_eq!(filter_recipes(&index, &by_hw).len(), 2);
    let arch_ids = |arch: &str| {
        let f = ListFilters {
            arch: Some(arch.into()),
            ..Default::default()
        };
        filter_recipes(&index, &f)
            .into_iter()
            .map(|r| r.id.as_str())
            .collect::<Vec<_>>()
    };
    assert_eq!(arch_ids("sm_120"), ["demo-rtx-5090"]);
    for arch in ["sm_89", "sm_86"] {
        assert!(arch_ids(arch).is_empty(), "{arch}");
    }
    let wildcard = RecipeEntry {
        kindling: Some(serde_json::json!({"tessera": {"arch": "sm_12*"}})),
        ..filtered[0].clone()
    };
    assert!(wildcard.matches_arch("SM_121") && !wildcard.matches_arch("sm_89"));
    assert!(wildcard.auto_select());

    let metal = ListFilters {
        backend: Some("metal".into()),
        ..Default::default()
    };
    assert!(filter_recipes(&index, &metal).is_empty());
    let (id, url, branch) = ("demo-rtx-5090", Some(url.as_str()), Some("main"));
    let resolved = resolve_recipe_target(&paths, id, None, url, branch)
        .await
        .unwrap();
    assert_eq!(resolved.model_name, "demo");
    assert!(resolved.recipe_toml.contains("kindlingai/demo@"));
    let out_dir = base.join("fetched");
    let dst = Some(out_dir.clone());
    let fetched = fetch_recipe_folder(&paths, id, dst, false, url, branch)
        .await
        .unwrap();
    assert!(fetched.copied_env);
    for name in ["recipe.toml", ".env", "README.md"] {
        assert!(out_dir.join(name).is_file(), "{name}");
    }
    let validated = check_recipe_path(&out_dir).unwrap();
    assert_eq!(validated.repos, vec!["kindlingai/demo".to_string()]);

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

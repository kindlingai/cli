use super::*;
use crate::paths::InstallMode;
use kindling_testkit::temp_state_dir as temp_dir;
use kindling_testkit_commands::recipes::mock_server;
#[tokio::test]
async fn recipes_against_mock() {
    let base = temp_dir("mock-http");
    let paths = Paths::with_root(base.join("state"), InstallMode::User);
    paths.ensure_layout().unwrap();

    let (url, server_handle) = mock_server().await;

    let index = fetch_index(&paths, Some(&url), Some("main")).await.unwrap();
    assert_eq!(index.recipes.len(), 3);
    let filtered = filter_recipes(&index, &ListFilters::default());
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].id, "demo-rtx-5090");
    let by_hw = filter_recipes(
        &index,
        &ListFilters {
            hardware: Some("geforce".to_string()),
            backend: Some("cuda".to_string()),
            model: Some("demo".to_string()),
            arch: None,
            include_retired: false,
        },
    );
    assert_eq!(by_hw.len(), 2);
    let arch_ids = |arch: &str| -> Vec<String> {
        filter_recipes(
            &index,
            &ListFilters {
                arch: Some(arch.to_string()),
                ..Default::default()
            },
        )
        .into_iter()
        .map(|r| r.id.clone())
        .collect()
    };
    assert_eq!(arch_ids("sm_120"), ["demo-rtx-5090"]);
    assert!(arch_ids("sm_89").is_empty());
    assert!(arch_ids("sm_86").is_empty());
    let wildcard = RecipeEntry {
        kindling: Some(serde_json::json!({"tessera": {"arch": "sm_12*"}})),
        ..filtered[0].clone()
    };
    assert!(wildcard.matches_arch("SM_121") && !wildcard.matches_arch("sm_89"));
    assert!(wildcard.auto_select());

    let wrong_backend = filter_recipes(
        &index,
        &ListFilters {
            backend: Some("metal".to_string()),
            ..Default::default()
        },
    );
    assert!(wrong_backend.is_empty());
    let resolved = resolve_recipe_target(&paths, "demo-rtx-5090", None, Some(&url), Some("main"))
        .await
        .unwrap();
    assert_eq!(resolved.model_name, "demo");
    assert!(resolved.recipe_toml.contains("kindlingai/demo@"));
    let out_dir = base.join("fetched");
    let fetched = fetch_recipe_folder(
        &paths,
        "demo-rtx-5090",
        Some(out_dir.clone()),
        false,
        Some(&url),
        Some("main"),
    )
    .await
    .unwrap();
    assert!(fetched.copied_env);
    assert!(out_dir.join("recipe.toml").is_file());
    assert!(out_dir.join(".env").is_file());
    assert!(out_dir.join("README.md").is_file());
    let validated = check_recipe_path(&out_dir).unwrap();
    assert_eq!(validated.repos, vec!["kindlingai/demo".to_string()]);

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

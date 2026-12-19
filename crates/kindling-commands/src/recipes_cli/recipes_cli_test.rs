use super::*;
use crate::paths::InstallMode;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-recipes-cli-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn start_mock_recipes_server() -> (String, tokio::task::JoinHandle<()>) {
    kindling_testkit::serve_recipes(mock_index(), None, MOCK_RECIPE_TOML, "PORT=8080\n").await
}

fn mock_index() -> String {
    kindling_testkit::recipe_index(
        Some("sm_120"),
        &[
            r#"{
      "id": "demo-rtx-5090-lowram",
      "path": "demo/rtx-5090/1x/lowram",
      "model": "demo",
      "hardware": "rtx-5090",
      "hardware_name": "RTX 5090",
      "count": 1,
      "status": "stable",
      "kindling": {
        "title": "Demo Model (low RAM)",
        "tessera": { "backend": "cuda", "arch": "sm_120", "auto_select": false }
      }
    }"#,
            r#"{
      "id": "old-retired-recipe",
      "path": "old/mac-mini-m4/1x/base",
      "model": "old",
      "hardware": "mac-mini-m4",
      "hardware_name": "Mac mini (M4)",
      "count": 1,
      "status": "retired",
      "kindling": {
        "title": "Old Model",
        "tessera": { "backend": "metal" }
      }
    }"#,
        ],
    )
}

const MOCK_RECIPE_TOML: &str = r#"name = "demo-rtx-5090"
about = "Demo recipe"

[weights]
hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "demo"
max_model_len = 8192
slots = 2
"#;

#[tokio::test]
async fn recipes_against_mock() {
    let base = temp_dir("mock-http");
    let paths = Paths::with_root(base.join("state"), InstallMode::User);
    paths.ensure_layout().unwrap();

    let (url, server_handle) = start_mock_recipes_server().await;

    let index = fetch_index(&paths, Some(&url), Some("main")).await.unwrap();
    assert_eq!(index.recipes.len(), 3);

    // Default filter excludes retired.
    let filtered = filter_recipes(&index, &ListFilters::default());
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].id, "demo-rtx-5090");

    // Filter by hardware alias and backend.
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

    // Arch filtering also honors `auto_select = false`.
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

    // Resolve/show recipe.toml.
    let resolved = resolve_recipe_target(&paths, "demo-rtx-5090", None, Some(&url), Some("main"))
        .await
        .unwrap();
    assert_eq!(resolved.model_name, "demo");
    assert!(resolved.recipe_toml.contains("kindlingai/demo@"));

    // Fetch recipe folder via HTTP + .env.example -> .env copy.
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

    // Check recipe validates fetched directory.
    let validated = check_recipe_path(&out_dir).unwrap();
    assert_eq!(validated.repos, vec!["kindlingai/demo".to_string()]);

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

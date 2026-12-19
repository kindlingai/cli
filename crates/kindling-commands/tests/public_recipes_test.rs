//! Public recipes consumption: docs/internals.md#tests-public-recipes

use kindling_commands::recipes_cli::{
    ListFilters, fetch_index, filter_recipes, find_recipe, parse_index, resolve_recipe_target,
};
use kindling_core::recipe::{validate_profile_choice, validate_recipe};
use kindling_testkit::recipes::{
    assert_index_consistent, fixture, ids, index_problems, qwen_5090, repo_arg,
};
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

#[tokio::test]
async fn tiers_stay_separate() {
    let (dir, paths) = fixture();
    let repo = repo_arg(&dir);
    let index = fetch_index(&paths, Some(&repo), None).await.unwrap();

    let kimi_filter = ListFilters {
        model: Some("kimi".into()),
        ..Default::default()
    };
    let kimi_ids = ids(&index, &kimi_filter);
    assert_eq!(
        kimi_ids,
        [
            "kimi-k3.1-pro-exlr8-tessera-6x-spark",
            "kimi-k3.1-pro-exlr8-tessera-3x-spark"
        ]
    );
    let shown: Vec<_> = filter_recipes(&index, &kimi_filter)
        .iter()
        .map(|r| (r.hardware_display(), r.status.clone()))
        .collect();
    assert_eq!(
        shown,
        [
            ("6x DGX Spark (GB10)".to_string(), "stable".to_string()),
            (
                "3x DGX Spark (GB10)".to_string(),
                "experimental".to_string()
            ),
        ]
    );

    // A bare model name lists both tiers, never picks.
    let err = find_recipe(&index, "kimi-k3.1-pro")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("-6x-spark") && err.contains("-3x-spark"),
        "{err}"
    );

    for (id, path, len, nodes) in [
        (
            "kimi-k3.1-pro-exlr8-tessera-3x-spark",
            "kimi-k3.1-pro/dgx-spark/3x/exlr8-tessera",
            32768,
            3,
        ),
        (
            "kimi-k3.1-pro-exlr8-tessera-6x-spark",
            "kimi-k3.1-pro/dgx-spark/6x/exlr8-tessera",
            114688,
            6,
        ),
    ] {
        assert_eq!(find_recipe(&index, id).unwrap().path, path);
        assert_eq!(find_recipe(&index, path).unwrap().id, id);
        let resolved = resolve_recipe_target(&paths, id, None, Some(&repo), None)
            .await
            .unwrap();
        assert_eq!(resolved.model_name, "kimi-k3.1-pro");
        assert!(
            resolved
                .recipe_toml
                .contains(&format!("max_model_len = {len}\n"))
        );
        assert!(resolved.recipe_toml.contains(&format!("gpus = {nodes} ")));
        let validated = validate_recipe(&resolved.recipe_toml).unwrap();
        assert_eq!(
            validated.pinned_repos.len(),
            2,
            "target and draft weights stay pinned"
        );
    }

    // Both tiers match `sm_121*` Sparks, no other family.
    for arch in ["sm_121", "SM_121A"] {
        let both = ids(
            &index,
            &ListFilters {
                arch: Some(arch.into()),
                model: Some("kimi".into()),
                ..Default::default()
            },
        );
        assert_eq!(both.len(), 2, "{arch}");
    }
    for arch in ["sm_120", "sm_89", "sm_12"] {
        let none = ids(
            &index,
            &ListFilters {
                arch: Some(arch.into()),
                model: Some("kimi".into()),
                ..Default::default()
            },
        );
        assert!(none.is_empty(), "{arch}: {none:?}");
    }
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn manual_never_auto() {
    let (dir, paths) = fixture();
    let repo = repo_arg(&dir);
    let index = fetch_index(&paths, Some(&repo), None).await.unwrap();
    let qwen = |arch: Option<&str>| {
        ids(
            &index,
            &ListFilters {
                model: Some("qwen4".into()),
                arch: arch.map(str::to_string),
                ..Default::default()
            },
        )
    };

    assert_eq!(
        qwen(None),
        [
            "qwen4-35b-a3b-exlr8-tessera-1x-rtx5090",
            "qwen4-35b-a3b-exlr8-small-tessera-1x-rtx5090",
            "qwen4-35b-a3b-exlr8-tessera-1x-rtx3090",
        ],
        "opt-in variants stay discoverable without an architecture"
    );
    // Blackwell: automatic plus arch-agnostic experimental, not opt-in.
    assert_eq!(
        qwen(Some("sm_120")),
        [
            "qwen4-35b-a3b-exlr8-tessera-1x-rtx5090",
            "qwen4-35b-a3b-exlr8-tessera-1x-rtx3090"
        ]
    );
    // Ampere and Ada never see the Blackwell-only pair.
    for arch in ["sm_86", "sm_89"] {
        assert_eq!(
            qwen(Some(arch)),
            ["qwen4-35b-a3b-exlr8-tessera-1x-rtx3090"],
            "{arch}"
        );
    }

    let manual = find_recipe(&index, "qwen4-35b-a3b-exlr8-small-tessera-1x-rtx5090").unwrap();
    assert!(
        !manual.auto_select() && manual.matches_arch("sm_120") && !manual.matches_arch("sm_89")
    );
    let resolved = resolve_recipe_target(&paths, &manual.id, None, Some(&repo), None)
        .await
        .unwrap();
    assert_eq!(resolved.model_name, "qwen4-35b-a3b");

    // Experimental stays listed. Retired only on request.
    let status = |all| -> BTreeSet<String> {
        filter_recipes(
            &index,
            &ListFilters {
                include_retired: all,
                ..Default::default()
            },
        )
        .into_iter()
        .map(|r| r.status.clone())
        .collect()
    };
    assert_eq!(
        status(false),
        BTreeSet::from(["stable".into(), "experimental".into()])
    );
    assert!(status(true).contains("retired"));
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn profiles_survive_flattening() {
    let (dir, paths) = fixture();
    let repo = repo_arg(&dir);
    let resolved = resolve_recipe_target(
        &paths,
        "qwen4-35b-a3b-exlr8-tessera-1x-rtx5090",
        None,
        Some(&repo),
        None,
    )
    .await
    .unwrap();
    let validated = validate_recipe(&resolved.recipe_toml).unwrap();
    assert_eq!(
        validated.profiles,
        ["ctx256k", "ctx256k-small", "full", "small"]
    );
    for name in &validated.profiles {
        assert!(
            validate_profile_choice(Some(name), &validated).is_ok(),
            "{name}"
        );
    }
    assert!(validate_profile_choice(Some("ctx512k"), &validated).is_err());

    let table: toml::Table = toml::from_str(&resolved.recipe_toml).unwrap();
    let profile = |name: &str| table["profile"][name].as_table().unwrap().clone();
    // Smaller hosts fall back to the unfiltered `default_profile`.
    assert_eq!(table["default_profile"].as_str(), Some("small"));
    assert!(profile("small").get("filter").is_none());
    assert_eq!(
        profile("full")["filter"]["min_host_gib"].as_float(),
        Some(56.0)
    );
    // The 256K ceiling lives in the profile, not `serve`.
    assert_eq!(table["serve"]["max_model_len"].as_integer(), Some(163840));
    for name in ["ctx256k", "ctx256k-small"] {
        assert_eq!(
            profile(name)["serve"]["max_model_len"].as_integer(),
            Some(262144),
            "{name}"
        );
    }

    // Unselectable or tied profiles are rejected, not shipped.
    let tied = resolved.recipe_toml.replace(
        "filter = { min_host_gib = 56.0, arch = \"sm_120*\" }",
        "filter = { min_host_gib = 88.0 }",
    );
    let err = validate_recipe(&tied).unwrap_err().message;
    assert!(
        err.contains("`ctx256k` and `full`") || err.contains("`full` and `ctx256k`"),
        "{err}"
    );
    let stringly = resolved
        .recipe_toml
        .replace("min_host_gib = 56.0,", "min_host_gib = \"56\",");
    assert!(validate_recipe(&stringly).is_err());
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn fixture_index_consistent() {
    let (dir, paths) = fixture();
    let index = fetch_index(&paths, Some(&repo_arg(&dir)), None)
        .await
        .unwrap();
    // The 3x/rtx3090 recipes are listed, not written.
    let mut trimmed = index.clone();
    trimmed
        .recipes
        .retain(|e| dir.join(&e.path).join("recipe.toml").is_file() || e.status == "retired");
    assert_index_consistent(&dir, &trimmed);

    // Equal-size automatic siblings with overlapping architectures are caught.
    let mut dup = trimmed.clone();
    let mut twin = dup
        .recipes
        .iter()
        .find(|e| e.id.ends_with("-1x-rtx5090"))
        .unwrap()
        .clone();
    twin.id.push_str("-twin");
    twin.path.push_str("-twin");
    fs::create_dir_all(dir.join(&twin.path)).unwrap();
    fs::write(dir.join(&twin.path).join("recipe.toml"), qwen_5090(true)).unwrap();
    dup.recipes.push(twin);
    let problems = index_problems(&dir, &dup);
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].contains("indistinguishable automatic picks"),
        "{problems:?}"
    );
    let _ = fs::remove_dir_all(dir);
}

#[test]
#[ignore = "set RECIPES_DIR to a kindlingai/recipes checkout or a generated public tree"]
fn corpus_consumer_contract() {
    let root = PathBuf::from(std::env::var("RECIPES_DIR").expect("RECIPES_DIR"));
    let raw = fs::read_to_string(root.join("index.json")).expect("index.json at RECIPES_DIR");
    let index = parse_index(&raw).expect("index.json parses with the CLI");
    assert!(!index.recipes.is_empty());
    assert_index_consistent(&root, &index);
}

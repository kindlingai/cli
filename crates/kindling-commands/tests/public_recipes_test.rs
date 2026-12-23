//! Public recipes consumption: docs/internals.md#tests-public-recipes
use kindling_commands::recipes_cli::*;
use kindling_core::recipe::{validate_profile_choice, validate_recipe};
use kindling_testkit::commands::recipes::*;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

#[tokio::test]
async fn lists_v2_models() {
    let t = Tree::load().await;
    assert_eq!(t.ids(None, false), ["kimi-k3.1-pro", "qwen4-35b-a3b"]);
    assert_eq!(
        t.ids(None, true),
        ["glm-5.3", "kimi-k3.1-pro", "qwen4-35b-a3b"]
    );
    assert_eq!(t.ids(Some("qwen"), false), ["qwen4-35b-a3b"]);
    assert_eq!(t.statuses(false), BTreeSet::from(["stable".into()]));
    assert!(t.statuses(true).contains("retired"));

    let (id, _) = find_v2_model(&t.index, "kimi-k3.1-pro").unwrap();
    assert_eq!(id, "kimi-k3.1-pro");
    let err = find_v2_model(&t.index, "kimi").unwrap_err().to_string();
    assert!(err.contains("kimi-k3.1-pro"), "{err}");

    let target = v2_target(
        &t.paths,
        "kimi-k3.1-pro",
        (None, Some(&t.repo), None),
        "0.8.5",
    )
    .await
    .unwrap();
    assert_eq!(target.served_name.as_deref(), Some("kimi-k3.1-pro"));
    assert!(target.recipe.ends_with("kimi-k3.1-pro"));

    let old_err = v2_target(
        &t.paths,
        "kimi-k3.1-pro",
        (None, Some(&t.repo), None),
        "0.8.4",
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(old_err.contains(">=0.8.5"), "{old_err}");
}

#[tokio::test]
async fn profiles_survive_flattening() {
    let t = Tree::load().await;
    let local = t.dir.join("local-qwen.toml");
    let raw = resolve_recipe_target(&local.display().to_string(), None)
        .unwrap()
        .recipe_toml;
    let v = validate_recipe(&raw).unwrap();
    assert_eq!(v.profiles, ["ctx256k", "ctx256k-small", "full", "small"]);
    for name in &v.profiles {
        assert!(validate_profile_choice(Some(name), &v).is_ok(), "{name}");
    }
    assert!(validate_profile_choice(Some("ctx512k"), &v).is_err());
    let table: toml::Table = toml::from_str(&raw).unwrap();
    let p = &table["profile"];
    assert_eq!(table["default_profile"].as_str(), Some("small"));
    assert!(p["small"].get("filter").is_none());
    assert_eq!(p["full"]["filter"]["min_host_gib"].as_float(), Some(56.0));
    assert_eq!(table["serve"]["max_model_len"].as_integer(), Some(163840));
    for name in ["ctx256k", "ctx256k-small"] {
        let limit = &p[name]["serve"]["max_model_len"];
        assert_eq!(limit.as_integer(), Some(262144), "{name}");
    }
    let tied = raw.replace(
        "filter = { min_host_gib = 56.0, arch = \"sm_120*\" }",
        "filter = { min_host_gib = 88.0 }",
    );
    let stringly = raw.replace("min_host_gib = 56.0,", "min_host_gib = \"56\",");
    let err = validate_recipe(&tied).unwrap_err().message;
    assert!(
        err.contains("`ctx256k` and `full`") || err.contains("`full` and `ctx256k`"),
        "{err}"
    );
    assert!(validate_recipe(&stringly).is_err());
}

#[tokio::test]
async fn fixture_index_consistent() {
    let t = Tree::load().await;
    assert_v2_index_consistent(&t.dir, &t.index);
}

#[test]
#[ignore = "set RECIPES_DIR to a kindlingai/recipes checkout or a generated public tree"]
fn corpus_consumer_contract() {
    let root = PathBuf::from(std::env::var("RECIPES_DIR").expect("RECIPES_DIR"));
    let raw = fs::read_to_string(root.join("index.v2.json")).expect("index.v2.json at RECIPES_DIR");
    let index = parse_index_v2(&raw).expect("index.v2.json parses with the CLI");
    assert!(!index.models.is_empty());
    assert_v2_index_consistent(&root, &index);
}

fn assert_v2_index_consistent(root: &Path, index: &RecipeIndexV2) {
    let mut failures = Vec::new();
    for (id, doc) in &index.models {
        let status = v2_status(doc);
        if !["stable", "experimental", "wip", "external", "retired", "-"].contains(&status) {
            failures.push(format!("{id}: unknown status `{status}`"));
        }
        if !find_v2_model(index, id).is_ok_and(|(found, _)| found == id) {
            failures.push(format!("{id}: does not resolve back to the entry"));
        }
        let file = root.join(id).join("model.json");
        if !file.is_file() {
            failures.push(format!("{id}: missing {}", file.display()));
        }
    }
    let errors = failures.join("\n");
    assert!(
        failures.is_empty(),
        "{} problems:\n{errors}",
        failures.len()
    );
}

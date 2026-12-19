//! Public recipes consumption: docs/internals.md#tests-public-recipes
use kindling_commands::recipes_cli::{ListFilters, filter_recipes, find_recipe, parse_index};
use kindling_core::recipe::{validate_profile_choice, validate_recipe};
use kindling_testkit_commands::recipes::*;
use std::{collections::BTreeSet, fs, path::PathBuf};

#[tokio::test]
async fn tiers_stay_separate() {
    let t = Tree::load().await;
    let index = &t.index;
    assert_eq!(t.ids("kimi", None), [TIERS[1].0, TIERS[0].0]);
    let filter = ListFilters {
        model: Some("kimi".into()),
        ..Default::default()
    };
    let shown: Vec<_> = filter_recipes(index, &filter)
        .into_iter()
        .map(|r| (r.hardware_display(), r.status.as_str()))
        .collect();
    let stable = ("6x DGX Spark (GB10)".into(), "stable");
    let experimental = ("3x DGX Spark (GB10)".into(), "experimental");
    assert_eq!(shown, [stable, experimental]);
    let err = find_recipe(index, "kimi-k3.1-pro").unwrap_err().to_string();
    assert!(
        err.contains("-6x-spark") && err.contains("-3x-spark"),
        "{err}"
    );
    for (id, path, len, nodes) in TIERS {
        assert_eq!(find_recipe(index, id).unwrap().path, path);
        assert_eq!(find_recipe(index, path).unwrap().id, id);
        let resolved = t.resolve(id).await;
        assert_eq!(resolved.model_name, "kimi-k3.1-pro");
        let raw = resolved.recipe_toml;
        assert!(raw.contains(&format!("max_model_len = {len}\n")));
        assert!(raw.contains(&format!("gpus = {nodes} ")));
        assert_eq!(validate_recipe(&raw).unwrap().pinned_repos.len(), 2);
    }
    for (arch, count) in [
        ("sm_121", 2),
        ("SM_121A", 2),
        ("sm_120", 0),
        ("sm_89", 0),
        ("sm_12", 0),
    ] {
        assert_eq!(t.ids("kimi", Some(arch)).len(), count, "{arch}");
    }
}

#[tokio::test]
async fn manual_never_auto() {
    let t = Tree::load().await;
    let qwen = |arch| t.ids("qwen4", arch);
    assert_eq!(qwen(None), [QWEN, MANUAL, AMPERE]);
    assert_eq!(qwen(Some("sm_120")), [QWEN, AMPERE]);
    for arch in ["sm_86", "sm_89"] {
        assert_eq!(qwen(Some(arch)), [AMPERE], "{arch}");
    }
    let m = find_recipe(&t.index, MANUAL).unwrap();
    assert!(!m.auto_select() && m.matches_arch("sm_120") && !m.matches_arch("sm_89"));
    assert_eq!(t.resolve(&m.id).await.model_name, "qwen4-35b-a3b");
    let expected = BTreeSet::from(["stable".into(), "experimental".into()]);
    assert_eq!(t.statuses(false), expected);
    assert!(t.statuses(true).contains("retired"));
}

#[tokio::test]
async fn profiles_survive_flattening() {
    let t = Tree::load().await;
    let raw = t.resolve(QWEN).await.recipe_toml;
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
    let (tied, stringly) = invalid_filters(&raw);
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
    let written = t.written();
    assert_index_consistent(&t.dir, &written);
    let problems = index_problems(&t.dir, &t.duplicate(&written));
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].contains("indistinguishable automatic picks"),
        "{problems:?}"
    );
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

use kindling_commands::recipes_cli::RecipeIndex;
use std::path::Path;
/// Index invariants consumers rely on, on the public format.
pub fn index_problems(root: &Path, index: &RecipeIndex) -> Vec<String> {
    let mut failures = Vec::new();
    let mut seen_ids = BTreeSet::new();
    let mut seen_paths = BTreeSet::new();
    for e in &index.recipes {
        if !seen_ids.insert(&e.id) {
            failures.push(format!("{}: duplicate id", e.id));
        }
        if !seen_paths.insert(&e.path) {
            failures.push(format!("{}: duplicate path {}", e.id, e.path));
        }
        if !["stable", "experimental", "wip", "external", "retired"].contains(&e.status.as_str()) {
            failures.push(format!("{}: unknown status `{}`", e.id, e.status));
        }
        match (find_recipe(index, &e.id), find_recipe(index, &e.path)) {
            (Ok(a), Ok(b)) if a.id == e.id && b.id == e.id => {}
            _ => failures.push(format!(
                "{}: id/path do not resolve back to the entry",
                e.id
            )),
        }
        if e.kindling.as_ref().and_then(|k| k.get("tessera")).is_none() {
            continue;
        }
        let file = root.join(&e.path).join("recipe.toml");
        match fs::read_to_string(&file) {
            Ok(text) => {
                if let Err(err) = validate_recipe(&text) {
                    failures.push(format!("{}: {}", file.display(), err.message));
                }
            }
            Err(err) => failures.push(format!("{}: {err}", file.display())),
        }
    }
    // Overlapping automatic picks would leave `kindling:<model>` ambiguous.
    let auto: Vec<&RecipeEntry> = index
        .recipes
        .iter()
        .filter(|e| e.status != "retired" && e.auto_select() && e.backend().is_some())
        .collect();
    let bytes = |e: &RecipeEntry| {
        e.kindling
            .as_ref()
            .and_then(|k| k["tessera"]["bytes"].as_u64())
    };
    for (i, a) in auto.iter().enumerate() {
        for b in &auto[i + 1..] {
            let overlap = a.arch().is_none()
                || b.arch().is_none()
                || a.matches_arch(b.arch().unwrap())
                || b.matches_arch(a.arch().unwrap());
            if (&a.model, a.backend(), a.count, bytes(a))
                == (&b.model, b.backend(), b.count, bytes(b))
                && overlap
            {
                failures.push(format!(
                    "{} and {} are indistinguishable automatic picks",
                    a.id, b.id
                ));
            }
        }
    }
    failures
}

pub fn assert_index_consistent(root: &Path, index: &RecipeIndex) {
    let failures = index_problems(root, index);
    assert!(
        failures.is_empty(),
        "{} problems:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

pub const QWEN: &str = "qwen4-35b-a3b-exlr8-tessera-1x-rtx5090";

pub const MANUAL: &str = "qwen4-35b-a3b-exlr8-small-tessera-1x-rtx5090";

pub const AMPERE: &str = "qwen4-35b-a3b-exlr8-tessera-1x-rtx3090";

pub const TIERS: [(&str, &str, u32, u32); 2] = [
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
];

pub fn invalid_filters(raw: &str) -> (String, String) {
    let tied = raw.replace(
        "filter = { min_host_gib = 56.0, arch = \"sm_120*\" }",
        "filter = { min_host_gib = 88.0 }",
    );
    let stringly = raw.replace("min_host_gib = 56.0,", "min_host_gib = \"56\",");
    (tied, stringly)
}

use kindling_commands::recipes_cli::RecipeEntry;

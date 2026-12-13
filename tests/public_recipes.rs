//! The CLI as a consumer of the public recipes repository: index entries, `recipe.toml` profiles,
//! architecture and host-memory selection, opt-in variants and multi-node tiers.
//!
//! The fixture repository follows the published layout (`index.json` plus
//! `<model>/<hardware>/<count>x/<variant>/recipe.toml`) and runs offline through a local-directory
//! origin. Opt-in corpus check, for a checkout or a generated copy of the public tree:
//! `RECIPES_DIR=<tree> cargo test --locked --test public_recipes -- --ignored`.

use kindling::paths::{InstallMode, Paths};
use kindling::recipe::{validate_profile_choice, validate_recipe};
use kindling::recipes_cli::{
    ListFilters, RecipeEntry, RecipeIndex, fetch_index, filter_recipes, find_recipe, parse_index,
    resolve_recipe_target,
};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

const INDEX: &str = r#"{
  "version": 1,
  "repo": "kindlingai/recipes",
  "hardware": {
    "dgx-spark": { "name": "DGX Spark (GB10)", "unit": "Spark", "aliases": ["ASUS GX10", "GB10"] },
    "rtx-5090": { "name": "RTX 5090", "unit": "GPU", "aliases": [] },
    "rtx-3090": { "name": "RTX 3090", "unit": "GPU", "aliases": ["RTX 4090"] }
  },
  "recipes": [
    {
      "id": "kimi-k3.1-pro-exlr8-tessera-6x-spark",
      "path": "kimi-k3.1-pro/dgx-spark/6x/exlr8-tessera",
      "model": "kimi-k3.1-pro", "hardware": "dgx-spark", "hardware_name": "DGX Spark (GB10)",
      "count": 6, "variant": "exlr8-tessera", "status": "stable",
      "kindling": {
        "version": 1, "id": "kimi-k3.1-pro-exlr8-tessera-6x-spark", "status": "stable",
        "title": "Kimi-K3.1-Pro",
        "tessera": { "backend": "cuda", "arch": "sm_121*", "bytes": 109491691728, "tesserax": ">=0.6.3" }
      }
    },
    {
      "id": "kimi-k3.1-pro-exlr8-tessera-3x-spark",
      "path": "kimi-k3.1-pro/dgx-spark/3x/exlr8-tessera",
      "model": "kimi-k3.1-pro", "hardware": "dgx-spark", "hardware_name": "DGX Spark (GB10)",
      "count": 3, "variant": "exlr8-tessera", "status": "experimental",
      "kindling": {
        "version": 1, "id": "kimi-k3.1-pro-exlr8-tessera-3x-spark", "status": "experimental",
        "title": "Kimi-K3.1-Pro",
        "tessera": { "backend": "cuda", "arch": "sm_121*", "bytes": 109491691728, "tesserax": ">=0.6.3" }
      }
    },
    {
      "id": "qwen4-35b-a3b-exlr8-tessera-1x-rtx5090",
      "path": "qwen4-35b-a3b/rtx-5090/1x/exlr8-tessera",
      "model": "qwen4-35b-a3b", "hardware": "rtx-5090", "hardware_name": "RTX 5090",
      "count": 1, "variant": "exlr8-tessera", "status": "stable",
      "kindling": {
        "version": 1, "id": "qwen4-35b-a3b-exlr8-tessera-1x-rtx5090", "status": "stable",
        "title": "Qwen4-35B-A3B",
        "tessera": { "backend": "cuda", "arch": "sm_120", "bytes": 23481594048, "tesserax": ">=0.7.4" }
      }
    },
    {
      "id": "qwen4-35b-a3b-exlr8-small-tessera-1x-rtx5090",
      "path": "qwen4-35b-a3b/rtx-5090/1x/exlr8-small-tessera",
      "model": "qwen4-35b-a3b", "hardware": "rtx-5090", "hardware_name": "RTX 5090",
      "count": 1, "variant": "exlr8-small-tessera", "status": "stable",
      "kindling": {
        "version": 1, "id": "qwen4-35b-a3b-exlr8-small-tessera-1x-rtx5090", "status": "stable",
        "title": "Qwen4-35B-A3B",
        "tessera": { "backend": "cuda", "arch": "sm_120", "bytes": 23481594048, "tesserax": ">=0.7.4", "auto_select": false }
      }
    },
    {
      "id": "qwen4-35b-a3b-exlr8-tessera-1x-rtx3090",
      "path": "qwen4-35b-a3b/rtx-3090/1x/exlr8-tessera",
      "model": "qwen4-35b-a3b", "hardware": "rtx-3090", "hardware_name": "RTX 3090",
      "count": 1, "variant": "exlr8-tessera", "status": "experimental",
      "kindling": {
        "version": 1, "id": "qwen4-35b-a3b-exlr8-tessera-1x-rtx3090", "status": "experimental",
        "title": "Qwen4-35B-A3B",
        "tessera": { "backend": "cuda", "bytes": 22775047168, "tesserax": ">=0.6.6" }
      }
    },
    {
      "id": "glm-5.3-exlr8-gr8-4x-spark",
      "path": "glm-5.3/dgx-spark/4x/exlr8-gr8",
      "model": "glm-5.3", "hardware": "dgx-spark", "hardware_name": "DGX Spark (GB10)",
      "count": 4, "variant": "exlr8-gr8", "status": "retired",
      "kindling": { "version": 1, "id": "glm-5.3-exlr8-gr8-4x-spark", "status": "retired", "title": "GLM-5.3" }
    }
  ]
}"#;

const WEIGHTS_FULL: &str =
    "kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4@161790ba2d977a2e954fbef3b63a50f693418761";
const WEIGHTS_SMALL: &str =
    "kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4@1466d79114ed2ba5f14226b1fa79220a3531eaf7";

/// One recipe per hardware tier, the way the exporter flattens a model's measured variants.
fn kimi(nodes: u32, max_model_len: u32, kv_cache_tokens: u32, slots: u32) -> String {
    format!(
        r#"name = "kimi-k31-pro-exlr8-gb10x{nodes}"
about = "Kimi-K3.1-Pro EXLR8 k1p5 across {nodes}x DGX Spark"
default_profile = "default"

[weights]
hf = "kindlingai/Kimi-K3.1-Pro-exlr8-k1p5@84b2e312cd722750104c1730ec89d468ef56760b"
extra = {{ draft = "Inferact/Kimi-K3.1-Pro-DSpark@50f5a10c9385fb9a225c534dda8f7a1f5ae87110" }}

[serve]
task = "generate"
served_model_name = "kimi-k3.1-pro"
manifest = "k1p5"
kv_dtype = "int4"
max_model_len = {max_model_len}
kv_cache_tokens = {kv_cache_tokens}
slots = {slots}
moe = "tp"
sums = "arx"
sum_wire = "fp8"

[profile.default]
about = "Measured default for {nodes} nodes"
filter = {{ backend = "cuda", arch = "sm_121*", gpus = {nodes} }}
"#
    )
}

fn qwen_5090(small_default: bool) -> String {
    let default = if small_default { "small" } else { "full" };
    format!(
        r#"name = "qwen4-35b-a3b-exlr8-rtx5090"
about = "Qwen4-35B-A3B on one RTX 5090"
default_profile = "{default}"

[weights]
hf = "{WEIGHTS_SMALL}"

[serve]
task = "generate"
served_model_name = "qwen4-35b-a3b"
manifest = "bit250"
kv_dtype = "fp8"
max_model_len = 163840
kv_cache_tokens = 163840
slots = 4

[profile.full]
about = "Full host PLE on hosts with at least 56 GiB RAM"
filter = {{ min_host_gib = 56.0 }}

[profile.full.weights]
hf = "{WEIGHTS_FULL}"

[profile.small]
about = "Small host PLE for smaller hosts"

[profile.ctx256k]
about = "256K context with the full host PLE"
filter = {{ min_host_gib = 56.0, arch = "sm_120*" }}

[profile.ctx256k.weights]
hf = "{WEIGHTS_FULL}"

[profile.ctx256k.serve]
max_model_len = 262144
kv_cache_tokens = 262144

[profile.ctx256k-small]
about = "256K context with the small host PLE"

[profile.ctx256k-small.serve]
max_model_len = 262144
kv_cache_tokens = 262144
"#
    )
}

fn fixture() -> (PathBuf, Paths) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kindling-public-recipes-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    let files = [
        ("index.json", INDEX.to_string()),
        (
            "kimi-k3.1-pro/dgx-spark/6x/exlr8-tessera/recipe.toml",
            kimi(6, 114688, 458752, 4),
        ),
        (
            "kimi-k3.1-pro/dgx-spark/3x/exlr8-tessera/recipe.toml",
            kimi(3, 32768, 131072, 2),
        ),
        (
            "qwen4-35b-a3b/rtx-5090/1x/exlr8-tessera/recipe.toml",
            qwen_5090(true),
        ),
        (
            "qwen4-35b-a3b/rtx-5090/1x/exlr8-small-tessera/recipe.toml",
            qwen_5090(true),
        ),
    ];
    for (rel, text) in files {
        let path = dir.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
    let paths = Paths::with_root(dir.join("state"), InstallMode::User);
    (dir, paths)
}

fn repo_arg(dir: &Path) -> String {
    format!("file://{}", dir.display())
}

fn ids(index: &RecipeIndex, filters: &ListFilters) -> Vec<String> {
    filter_recipes(index, filters)
        .into_iter()
        .map(|r| r.id.clone())
        .collect()
}

#[tokio::test]
async fn multi_node_tiers_stay_separate_and_resolve_to_their_own_recipe() {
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

    // A model name alone is ambiguous across tiers and must list both, never pick one.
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

    // Both tiers match a Spark of any `sm_121*` revision and neither matches another family.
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
async fn manual_variants_are_listed_and_fetchable_but_never_auto_selected() {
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
    // Blackwell: the automatic one plus the arch-agnostic experimental card, not the opt-in sibling.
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

    // Experimental stays listed; retired only on request.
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
async fn named_profiles_and_host_ram_fallback_survive_flattening() {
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
    // Hosts below the filtered tiers fall back to `default_profile`, which carries no filter.
    assert_eq!(table["default_profile"].as_str(), Some("small"));
    assert!(profile("small").get("filter").is_none());
    assert_eq!(
        profile("full")["filter"]["min_host_gib"].as_float(),
        Some(56.0)
    );
    // The 256K ceiling lives in the profile, not in the shared serve table.
    assert_eq!(table["serve"]["max_model_len"].as_integer(), Some(163840));
    for name in ["ctx256k", "ctx256k-small"] {
        assert_eq!(
            profile(name)["serve"]["max_model_len"].as_integer(),
            Some(262144),
            "{name}"
        );
    }

    // A profile that cannot be selected or that ties with another is rejected, not shipped.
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

/// Index-level invariants every consumer relies on, checked on the real public format.
fn index_problems(root: &Path, index: &RecipeIndex) -> Vec<String> {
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
    // Two automatic picks for one model, backend, node count and size whose architectures can
    // both match leave `kindling:<model>` with nothing to choose between.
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

fn assert_index_consistent(root: &Path, index: &RecipeIndex) {
    let failures = index_problems(root, index);
    assert!(
        failures.is_empty(),
        "{} problems:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn fixture_index_is_consistent() {
    let (dir, paths) = fixture();
    let index = fetch_index(&paths, Some(&repo_arg(&dir)), None)
        .await
        .unwrap();
    // The 3x/rtx3090 recipes are listed but not written to disk in this fixture.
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

use kindling_commands::recipes_cli::{
    ListFilters, RecipeEntry, RecipeIndex, filter_recipes, find_recipe,
};
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::recipe::validate_recipe;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

fn index_entry(
    (model, title): (&str, &str),
    (hardware, hardware_name, suffix): (&str, &str, &str),
    count: u32,
    variant: &str,
    status: &str,
    tessera: Option<Value>,
) -> Value {
    let id = format!("{model}-{variant}-{count}x-{suffix}");
    let mut kindling = json!({"version": 1,"id": id,"status": status,"title": title});
    if let Some(tessera) = tessera {
        kindling["tessera"] = tessera;
    }
    json!({
        "id": id,"path": format!("{model}/{hardware}/{count}x/{variant}"),
        "model": model,"hardware": hardware,"hardware_name": hardware_name,
        "count": count,"variant": variant,"status": status,"kindling": kindling
    })
}

fn recipe_index() -> String {
    let kimi = ("kimi-k3.1-pro", "Kimi-K3.1-Pro");
    let qwen = ("qwen4-35b-a3b", "Qwen4-35B-A3B");
    let spark = ("dgx-spark", "DGX Spark (GB10)", "spark");
    let rtx = ("rtx-5090", "RTX 5090", "rtx5090");
    let gb10 =
        json!({"backend": "cuda","arch": "sm_121*","bytes": 109491691728u64,"tesserax": ">=0.6.3"});
    let full =
        json!({"backend": "cuda","arch": "sm_120","bytes": 23481594048u64,"tesserax": ">=0.7.4"});
    let mut small = full.clone();
    small["auto_select"] = json!(false);
    let rtx3090 = json!({"backend": "cuda","bytes": 22775047168u64,"tesserax": ">=0.6.6"});
    let recipes = [
        index_entry(
            kimi,
            spark,
            6,
            "exlr8-tessera",
            "stable",
            Some(gb10.clone()),
        ),
        index_entry(kimi, spark, 3, "exlr8-tessera", "experimental", Some(gb10)),
        index_entry(qwen, rtx, 1, "exlr8-tessera", "stable", Some(full)),
        index_entry(qwen, rtx, 1, "exlr8-small-tessera", "stable", Some(small)),
        index_entry(
            qwen,
            ("rtx-3090", "RTX 3090", "rtx3090"),
            1,
            "exlr8-tessera",
            "experimental",
            Some(rtx3090),
        ),
        index_entry(
            ("glm-5.3", "GLM-5.3"),
            spark,
            4,
            "exlr8-gr8",
            "retired",
            None,
        ),
    ];
    json!({
        "version": 1,
        "repo": "kindlingai/recipes",
        "hardware": {
            "dgx-spark": { "name": "DGX Spark (GB10)", "unit": "Spark", "aliases": ["ASUS GX10", "GB10"] },
            "rtx-5090": { "name": "RTX 5090", "unit": "GPU", "aliases": [] },
            "rtx-3090": { "name": "RTX 3090", "unit": "GPU", "aliases": ["RTX 4090"] }
        },
        "recipes": recipes
    }).to_string()
}

const WEIGHTS_FULL: &str =
    "kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4@161790ba2d977a2e954fbef3b63a50f693418761";

const WEIGHTS_SMALL: &str =
    "kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4@1466d79114ed2ba5f14226b1fa79220a3531eaf7";

/// One recipe per hardware tier, flattened like the exporter.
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
        ("index.json", recipe_index()),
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

pub async fn mock_server() -> (String, tokio::task::JoinHandle<()>) {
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
pub struct Tree {
    pub dir: PathBuf,
    pub index: RecipeIndex,
    paths: Paths,
    repo: String,
}
impl Drop for Tree {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}
impl Tree {
    pub async fn load() -> Self {
        let (dir, paths) = fixture();
        let repo = repo_arg(&dir);
        let index = kindling_commands::recipes_cli::fetch_index(&paths, Some(&repo), None)
            .await
            .unwrap();
        Self {
            dir,
            index,
            paths,
            repo,
        }
    }
    pub fn ids(&self, model: &str, arch: Option<&str>) -> Vec<String> {
        ids(
            &self.index,
            &ListFilters {
                model: Some(model.into()),
                arch: arch.map(str::to_string),
                ..Default::default()
            },
        )
    }
    pub async fn resolve(&self, id: &str) -> kindling_commands::recipes_cli::ResolvedRecipe {
        kindling_commands::recipes_cli::resolve_recipe_target(
            &self.paths,
            id,
            None,
            Some(&self.repo),
            None,
        )
        .await
        .unwrap()
    }
    pub fn statuses(&self, include_retired: bool) -> BTreeSet<String> {
        filter_recipes(
            &self.index,
            &ListFilters {
                include_retired,
                ..Default::default()
            },
        )
        .into_iter()
        .map(|r| r.status.clone())
        .collect()
    }
    pub fn written(&self) -> RecipeIndex {
        let dir = &self.dir;
        let index = &self.index;
        let mut trimmed = index.clone();
        trimmed
            .recipes
            .retain(|e| dir.join(&e.path).join("recipe.toml").is_file() || e.status == "retired");
        trimmed
    }
    pub fn duplicate(&self, trimmed: &RecipeIndex) -> RecipeIndex {
        let dir = &self.dir;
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
        dup
    }
}
pub fn invalid_filters(raw: &str) -> (String, String) {
    let tied = raw.replace(
        "filter = { min_host_gib = 56.0, arch = \"sm_120*\" }",
        "filter = { min_host_gib = 88.0 }",
    );
    let stringly = raw.replace("min_host_gib = 56.0,", "min_host_gib = \"56\",");
    (tied, stringly)
}

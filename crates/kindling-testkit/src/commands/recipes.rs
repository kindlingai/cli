use kindling_commands::recipes_cli::{ListFilters, RecipeIndexV2, list_v2};
use kindling_local::paths::{InstallMode, Paths};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub const MOCK_INDEX_V2: &str = r#"{"schema": "2.0.0", "repo": "kindlingai/recipes", "models": {
  "demo": {
    "schema": "2.0.0", "kind": "model", "model": {"id": "demo", "title": "Demo Model"},
    "base": {"min_tesserax": ">=0.8.5", "serve": {"served_model_name": "demo"}},
    "variants": [{"name": "bit400", "default": true, "status": "experimental"}, {"name": "bit300", "status": "stable"}]
  },
  "demo2": {
    "schema": "2.0.0", "kind": "model", "model": {"id": "demo2", "title": "Second Model"},
    "base": {"min_tesserax": ">=0.8.5", "serve": {"served_model_name": "demo2"}},
    "variants": [{"name": "bit400", "default": true, "status": "stable"}]
  }
}}"#;

const WEIGHTS_FULL: &str =
    "kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4@161790ba2d977a2e954fbef3b63a50f693418761";

const WEIGHTS_SMALL: &str =
    "kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4@1466d79114ed2ba5f14226b1fa79220a3531eaf7";

fn v2_model(id: &str, title: &str, min_tesserax: &str, variants: Value) -> Value {
    json!({
        "schema": "2.0.0",
        "kind": "model",
        "model": { "id": id, "title": title },
        "base": {
            "min_tesserax": min_tesserax,
            "serve": { "served_model_name": id }
        },
        "variants": variants
    })
}

fn recipe_index_v2() -> Value {
    json!({
        "schema": "2.0.0",
        "repo": "kindlingai/recipes",
        "models": {
            "kimi-k3.1-pro": v2_model(
                "kimi-k3.1-pro",
                "Kimi-K3.1-Pro",
                ">=0.8.5",
                json!([{"name": "k1p5", "default": true, "status": "stable"}])
            ),
            "qwen4-35b-a3b": v2_model(
                "qwen4-35b-a3b",
                "Qwen4-35B-A3B",
                ">=0.8.4",
                json!([
                    {"name": "bit250", "default": true, "status": "stable"},
                    {"name": "bit400", "status": "experimental"}
                ])
            ),
            "glm-5.3": v2_model(
                "glm-5.3",
                "GLM-5.3",
                ">=0.8.4",
                json!([{"name": "gr8", "default": true, "status": "retired"}])
            )
        }
    })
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
    let idx = recipe_index_v2();
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("index.v2.json"), idx.to_string()).unwrap();
    for (id, doc) in idx["models"].as_object().unwrap() {
        let model_dir = dir.join(id);
        fs::create_dir_all(&model_dir).unwrap();
        fs::write(model_dir.join("model.json"), doc.to_string()).unwrap();
    }
    fs::write(dir.join("local-qwen.toml"), qwen_5090(true)).unwrap();
    let paths = Paths::with_root(dir.join("state"), InstallMode::User);
    (dir, paths)
}

fn repo_arg(dir: &Path) -> String {
    format!("file://{}", dir.display())
}

pub async fn mock_server() -> (
    String,
    Arc<std::sync::Mutex<Vec<String>>>,
    tokio::task::JoinHandle<()>,
) {
    let idx = json!({
        "schema": "2.0.0",
        "repo": "kindlingai/recipes",
        "models": {
            "demo": v2_model(
                "demo",
                "Demo Model",
                ">=0.8.5",
                json!([
                    {"name": "bit400", "default": true, "status": "stable"},
                    {"name": "bit300", "status": "experimental"}
                ])
            ),
            "old-retired-recipe": v2_model(
                "old-retired-recipe",
                "Old Model",
                ">=0.8.4",
                json!([{"name": "base", "default": true, "status": "retired"}])
            )
        }
    });
    let demo_doc = idx["models"]["demo"].to_string();
    crate::serve_recipes(&idx.to_string(), &demo_doc, "PORT=8080\n").await
}

/// Serves unsafe v2 model and overlay documents for staging checks.
pub async fn mock_unsafe_server() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let idx = json!({
        "schema": "2.0.0",
        "models": {
            "evil-model": {
                "schema": "2.0.0", "kind": "model", "model": {"id": "evil-model"},
                "base": {"serve": {"evil_key": true}},
                "variants": [{"name": "v1", "status": "stable"}]
            },
            "evil-ov": {
                "schema": "2.0.0", "kind": "model", "model": {"id": "evil-ov"},
                "base": {"serve": {"task": "generate"}},
                "variants": [{"name": "v1", "status": "stable"}]
            }
        }
    });
    let ov = json!({
        "schema": "2.0.0",
        "overlays": {
            "evil-ov": {
                "schema": "2.0.0", "kind": "overlays",
                "overlays": {"cuda": {"scoped": [{"serve": {"evil_key": true}}]}}
            }
        }
    });
    let routes = std::collections::BTreeMap::from([
        ("/main/index.v2.json".into(), idx.to_string().into_bytes()),
        ("/main/overlays.v2.json".into(), ov.to_string().into_bytes()),
    ]);
    (url, crate::serve_routes(listener, routes))
}

pub struct Tree {
    pub dir: PathBuf,
    pub index: RecipeIndexV2,
    pub paths: Paths,
    pub repo: String,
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
        let index = kindling_commands::recipes_cli::fetch_index_v2(&paths, Some(&repo), None)
            .await
            .unwrap();
        Self {
            dir,
            index,
            paths,
            repo,
        }
    }

    pub fn ids(&self, model: Option<&str>, include_retired: bool) -> Vec<String> {
        list_v2(
            &self.index,
            &ListFilters {
                model: model.map(str::to_string),
                include_retired,
            },
        )
        .into_iter()
        .map(|r| r.id)
        .collect()
    }

    pub fn statuses(&self, include_retired: bool) -> BTreeSet<String> {
        list_v2(
            &self.index,
            &ListFilters {
                include_retired,
                ..Default::default()
            },
        )
        .into_iter()
        .map(|r| r.status)
        .collect()
    }
}

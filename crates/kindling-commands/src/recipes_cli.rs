use crate::guard::{TesseraxSizeOutput, parse_size_json};
use crate::local_state::{sanitize_model_name, synthesize_pinned_hf_recipe};
use crate::machine::{P2pEnv, apply_tesserax_env};
use crate::paths::{Paths, write_atomic};
use crate::recipe::{parse_pinned_hf_parts, validate_recipe};
use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::time::{Duration, SystemTime};
use tokio::process::Command as TokioCommand;

const DEFAULT_RECIPES_REPO: &str = "kindlingai/recipes";
const DEFAULT_RECIPES_REF: &str = "main";
const INDEX_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecipeIndex {
    pub version: u32,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub hardware: BTreeMap<String, HardwareInfo>,
    #[serde(default)]
    pub recipes: Vec<RecipeEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HardwareInfo {
    pub name: String,
    #[serde(default)]
    pub unit: String,
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecipeEntry {
    pub id: String,
    pub path: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub hardware: String,
    #[serde(default)]
    pub hardware_name: String,
    #[serde(default)]
    pub count: u32,
    #[serde(default)]
    pub variant: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub kindling: Option<serde_json::Value>,
}

impl RecipeEntry {
    pub fn backend(&self) -> Option<&str> {
        self.kindling
            .as_ref()?
            .get("tessera")?
            .get("backend")?
            .as_str()
    }

    /// Tuned GPU arch (`tessera.arch`, e.g. `sm_120` or `*` glob).
    pub fn arch(&self) -> Option<&str> {
        self.kindling
            .as_ref()?
            .get("tessera")?
            .get("arch")?
            .as_str()
    }

    /// Whether automatic selectors may pick this recipe (`tessera.auto_select`, default true).
    pub fn auto_select(&self) -> bool {
        self.kindling
            .as_ref()
            .and_then(|k| k.get("tessera")?.get("auto_select")?.as_bool())
            .unwrap_or(true)
    }

    /// Arch-agnostic without `tessera.arch`, else must match `device_arch`.
    pub fn matches_arch(&self, device_arch: &str) -> bool {
        self.arch()
            .is_none_or(|want| crate::recipe::glob_match(want, device_arch))
    }

    pub fn title(&self) -> Option<&str> {
        self.kindling.as_ref()?.get("title")?.as_str()
    }

    pub fn kindling_variant(&self) -> Option<&str> {
        self.kindling.as_ref()?.get("variant")?.as_str()
    }

    pub fn summary(&self) -> Option<&str> {
        self.kindling.as_ref()?.get("summary")?.as_str()
    }

    pub fn external_source(&self) -> Option<(&str, Option<&str>)> {
        let src = self.kindling.as_ref()?.get("source")?;
        let repo = src.get("repo")?.as_str()?;
        let git_ref = src.get("ref").and_then(|v| v.as_str());
        Some((repo, git_ref))
    }

    pub fn hardware_display(&self) -> String {
        let count = self.count.max(1);
        let name = if self.hardware_name.is_empty() {
            self.hardware.as_str()
        } else {
            self.hardware_name.as_str()
        };
        format!("{count}x {name}")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RepoOrigin {
    LocalDir(PathBuf),
    GitHub { owner: String, name: String },
    HttpBase(String),
}

impl RepoOrigin {
    pub fn parse(raw: Option<&str>) -> Self {
        let input = raw
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                std::env::var("KINDLING_RECIPES_REPO")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_else(|| DEFAULT_RECIPES_REPO.to_string());

        if let Some(stripped) = input.strip_prefix("file://") {
            return Self::LocalDir(PathBuf::from(stripped));
        }

        if let Some(rest) = input
            .strip_prefix("https://github.com/")
            .or_else(|| input.strip_prefix("http://github.com/"))
        {
            let cleaned = rest.trim_end_matches('/').trim_end_matches(".git");
            if let Some((owner, name)) = cleaned.split_once('/')
                && !owner.is_empty()
                && !name.is_empty()
                && !name.contains('/')
            {
                return Self::GitHub {
                    owner: owner.to_string(),
                    name: name.to_string(),
                };
            }
        }

        if input.starts_with("http://") || input.starts_with("https://") {
            return Self::HttpBase(input.trim_end_matches('/').to_string());
        }

        let candidate = Path::new(&input);
        if candidate.exists() {
            let abs = fs::canonicalize(candidate).unwrap_or_else(|_| candidate.to_path_buf());
            return Self::LocalDir(abs);
        }

        if let Some((owner, name)) = input.trim_end_matches(".git").split_once('/')
            && !owner.is_empty()
            && !name.is_empty()
            && !name.contains('/')
        {
            return Self::GitHub {
                owner: owner.to_string(),
                name: name.to_string(),
            };
        }

        Self::GitHub {
            owner: "kindlingai".to_string(),
            name: "recipes".to_string(),
        }
    }

    pub fn raw_index_url(&self, git_ref: &str, file: &str) -> Option<String> {
        match self {
            Self::GitHub { owner, name } => Some(format!(
                "https://raw.githubusercontent.com/{owner}/{name}/{git_ref}/{file}"
            )),
            Self::HttpBase(base) => Some(format!("{base}/{git_ref}/{file}")),
            Self::LocalDir(_) => None,
        }
    }

    pub fn raw_file_url(&self, git_ref: &str, rel_path: &str) -> Option<String> {
        let rel = rel_path.trim_start_matches('/');
        match self {
            Self::GitHub { owner, name } => Some(format!(
                "https://raw.githubusercontent.com/{owner}/{name}/{git_ref}/{rel}"
            )),
            Self::HttpBase(base) => Some(format!("{base}/{git_ref}/{rel}")),
            Self::LocalDir(_) => None,
        }
    }

    pub fn git_url(&self) -> Option<String> {
        match self {
            Self::GitHub { owner, name } => Some(format!("https://github.com/{owner}/{name}.git")),
            Self::LocalDir(dir) => Some(format!("file://{}", dir.display())),
            Self::HttpBase(base) if base.ends_with(".git") => Some(base.clone()),
            Self::HttpBase(_) => None,
        }
    }

    pub fn cache_key(&self, git_ref: &str) -> String {
        let label = match self {
            Self::GitHub { owner, name } => format!("gh:{owner}/{name}@{git_ref}"),
            Self::HttpBase(base) => format!("http:{base}@{git_ref}"),
            Self::LocalDir(dir) => format!("dir:{}@{git_ref}", dir.display()),
        };
        let digest = Sha256::digest(label.as_bytes());
        hex_prefix_16(&digest)
    }
}

fn hex_prefix_16(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(16);
    for b in bytes.iter().take(8) {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn resolve_ref(explicit: Option<&str>) -> String {
    explicit
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            std::env::var("KINDLING_RECIPES_REF")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_RECIPES_REF.to_string())
}

fn is_offline_mode() -> bool {
    std::env::var("KINDLING_OFFLINE")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"))
}

fn build_recipes_http_client(origin: &RepoOrigin) -> Result<Client> {
    let mut builder = Client::builder().timeout(Duration::from_secs(30));
    if let RepoOrigin::HttpBase(base) = origin
        && (base.starts_with("http://127.0.0.1") || base.starts_with("http://localhost"))
    {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .context("failed to build HTTP client for recipes")
}

/// Loads the repository's `index.json`, caching under `<state>/cache/recipes/`.
pub async fn fetch_index(
    paths: &Paths,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<RecipeIndex> {
    fetch_index_file(paths, repo, git_ref, "index.json", parse_index).await
}

/// Loads `index.v2.json`. A missing or unreadable file is empty.
pub async fn fetch_index_v2(
    paths: &Paths,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> RecipeIndexV2 {
    fetch_index_file(paths, repo, git_ref, "index.v2.json", parse_index_v2)
        .await
        .unwrap_or_default()
}

async fn fetch_index_file<T>(
    paths: &Paths,
    repo: Option<&str>,
    git_ref: Option<&str>,
    file: &str,
    parse: fn(&str) -> Result<T>,
) -> Result<T> {
    let origin = RepoOrigin::parse(repo);
    let resolved_ref = resolve_ref(git_ref);

    if let RepoOrigin::LocalDir(ref dir) = origin {
        let raw = if let Some(explicit_ref) = git_ref {
            let at_ref = run_git(&["show", &format!("{explicit_ref}:{file}")], Some(dir));
            // index.json alone may fall back to the working tree.
            match at_ref {
                Err(_) if file == "index.json" => fs::read_to_string(dir.join(file))
                    .with_context(|| format!("failed to read local {file}"))?,
                other => other?,
            }
        } else {
            let direct = dir.join(file);
            if direct.is_file() {
                fs::read_to_string(&direct)
                    .with_context(|| format!("failed to read {}", direct.display()))?
            } else {
                run_git(&["show", &format!("HEAD:{file}")], Some(dir))?
            }
        };
        return parse(&raw);
    }

    let cache_dir = paths.recipes_cache_dir();
    let cache_file = cache_dir.join(format!("{}-{file}", origin.cache_key(&resolved_ref)));

    if is_offline_mode() {
        let cached = fs::read_to_string(&cache_file).with_context(|| {
            format!(
                "offline mode enabled and no cached recipe index at {}",
                cache_file.display()
            )
        })?;
        return parse(&cached);
    }

    // TTL cache for remotes only, so localhost tests see updates.
    let use_ttl_cache = !matches!(origin, RepoOrigin::HttpBase(_));
    if use_ttl_cache
        && let Ok(meta) = fs::metadata(&cache_file)
        && let Ok(modified) = meta.modified()
        && SystemTime::now()
            .duration_since(modified)
            .is_ok_and(|age| age < INDEX_CACHE_TTL)
        && let Ok(raw) = fs::read_to_string(&cache_file)
        && let Ok(idx) = parse(&raw)
    {
        return Ok(idx);
    }

    let client = build_recipes_http_client(&origin)?;
    let url = origin
        .raw_index_url(&resolved_ref, file)
        .with_context(|| format!("cannot build {file} URL"))?;

    let mut fetched = fetch_text_url(&client, &url).await;
    if fetched.is_err()
        && let RepoOrigin::HttpBase(ref base) = origin
    {
        let fallback_url = format!("{base}/{file}");
        if let Ok(text) = fetch_text_url(&client, &fallback_url).await {
            fetched = Ok(text);
        }
    }

    match fetched {
        Ok(raw) => {
            let index = parse(&raw)?;
            let _ = write_atomic(&cache_file, raw.as_bytes(), false);
            Ok(index)
        }
        Err(err) => {
            // A missing v2 index is final, not a stale-cache case.
            if file != "index.json" && err.to_string().ends_with("status 404") {
                let _ = fs::remove_file(&cache_file);
                return Err(err);
            }
            if let Ok(cached) = fs::read_to_string(&cache_file)
                && let Ok(index) = parse(&cached)
            {
                eprintln!("kindling: failed to refresh recipes index ({err}); using cached index");
                return Ok(index);
            }
            Err(err).with_context(|| format!("failed to fetch recipe index from {url}"))
        }
    }
}

async fn fetch_text_url(client: &Client, url: &str) -> Result<String> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("HTTP GET {url} failed"))?;
    if !resp.status().is_success() {
        bail!("HTTP GET {url} returned status {}", resp.status().as_u16());
    }
    resp.text()
        .await
        .with_context(|| format!("failed to read response body from {url}"))
}

pub fn parse_index(raw: &str) -> Result<RecipeIndex> {
    let index: RecipeIndex =
        serde_json::from_str(raw).context("failed to parse recipes index.json")?;
    if index.version != 1 {
        bail!(
            "recipes index.json version {} is not supported; update kindling",
            index.version
        );
    }
    Ok(index)
}

/// The repository's `index.v2.json`: model id to model document.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecipeIndexV2 {
    #[serde(default)]
    pub schema: String,
    #[serde(default)]
    pub models: BTreeMap<String, serde_json::Value>,
}

fn parse_index_v2(raw: &str) -> Result<RecipeIndexV2> {
    let index: RecipeIndexV2 =
        serde_json::from_str(raw).context("failed to parse recipes index.v2.json")?;
    if !index.schema.starts_with("2.") {
        bail!(
            "recipes index.v2.json schema `{}` is not supported",
            index.schema
        );
    }
    Ok(index)
}

/// First engine release that resolves v2 recipes.
const MIN_TESSERAX_V2: &str = "0.8.4";

fn engine_at_least(version: &str, floor: &str) -> bool {
    let parse = |v: &str| {
        let v = v.trim();
        semver::Version::parse(v.strip_prefix('v').unwrap_or(v))
    };
    matches!((parse(version), parse(floor)), (Ok(have), Ok(floor)) if have >= floor)
}

/// Whether engine `version` meets the model's `base.min_tesserax`.
fn engine_runs_v2(doc: &serde_json::Value, version: &str) -> bool {
    let gate = doc["base"]["min_tesserax"].as_str();
    let floor = gate.and_then(|g| g.strip_prefix(">="));
    engine_at_least(version, MIN_TESSERAX_V2) && engine_at_least(version, floor.unwrap_or("0.0.0"))
}

/// A bare id: not a path or pinned ref.
pub fn is_bare_id(target: &str) -> bool {
    let t = target.trim();
    !t.is_empty() && !Path::new(t).exists() && parse_pinned_hf_parts(t).is_none()
}

/// The engine's `--recipe` for v2 model `id`, if readable.
fn v2_recipe_arg(id: &str, repo: Option<&str>, git_ref: Option<&str>) -> Option<String> {
    match RepoOrigin::parse(repo) {
        RepoOrigin::LocalDir(dir) if git_ref.is_none() => {
            let folder = dir.join(id);
            let found = folder.join("model.json").is_file();
            found.then(|| folder.display().to_string())
        }
        // The engine fetches this repo itself, ignoring offline mode.
        RepoOrigin::GitHub { owner, name }
            if format!("{owner}/{name}") == DEFAULT_RECIPES_REPO && !is_offline_mode() =>
        {
            Some(format!("kindling:{id}@{}", resolve_ref(git_ref)))
        }
        _ => None,
    }
}

/// A v2 model the engine resolves, and its served name.
#[derive(Debug, Clone)]
pub struct V2Target {
    pub recipe: String,
    pub served_name: String,
}

/// `target` as a v2 model this engine can run.
pub async fn v2_target(
    paths: &Paths,
    target: &str,
    repo: Option<&str>,
    git_ref: Option<&str>,
    version: &str,
) -> Option<V2Target> {
    let target = target.trim();
    if !is_bare_id(target) || !engine_at_least(version, MIN_TESSERAX_V2) {
        return None;
    }
    let recipe = v2_recipe_arg(target, repo, git_ref)?;
    let index = fetch_index_v2(paths, repo, git_ref).await;
    let doc = index.models.get(target)?;
    if !engine_runs_v2(doc, version) {
        return None;
    }
    let served_name = [
        &doc["base"]["serve"]["served_model_name"],
        &doc["model"]["default_model_name"],
    ]
    .iter()
    .find_map(|v| v.as_str())
    .unwrap_or(target)
    .to_string();
    Some(V2Target {
        recipe,
        served_name,
    })
}

#[derive(Debug, Clone, Default)]
pub struct ListFilters {
    pub hardware: Option<String>,
    pub backend: Option<String>,
    pub model: Option<String>,
    /// Auto-select for this arch, dropping `auto_select = false` recipes.
    pub arch: Option<String>,
    pub include_retired: bool,
}

pub fn filter_recipes<'a>(index: &'a RecipeIndex, filters: &ListFilters) -> Vec<&'a RecipeEntry> {
    let hw_q = filters
        .hardware
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let backend_q = filters
        .backend
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let arch_q = filters
        .arch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let model_q = filters
        .model
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    index
        .recipes
        .iter()
        .filter(|r| filters.include_retired || r.status != "retired")
        .filter(|r| {
            let Some(ref q) = hw_q else {
                return true;
            };
            if r.hardware.to_ascii_lowercase().contains(q)
                || r.hardware_name.to_ascii_lowercase().contains(q)
            {
                return true;
            }
            if let Some(info) = index.hardware.get(&r.hardware) {
                return info.name.to_ascii_lowercase().contains(q)
                    || info
                        .aliases
                        .iter()
                        .any(|a| a.to_ascii_lowercase().contains(q));
            }
            false
        })
        .filter(|r| {
            let Some(ref q) = backend_q else {
                return true;
            };
            r.backend()
                .is_some_and(|b| b.to_ascii_lowercase().contains(q))
        })
        .filter(|r| {
            let Some(arch) = arch_q else {
                return true;
            };
            r.auto_select() && r.matches_arch(arch)
        })
        .filter(|r| {
            let Some(ref q) = model_q else {
                return true;
            };
            r.model.to_ascii_lowercase().contains(q)
                || r.id.to_ascii_lowercase().contains(q)
                || r.title()
                    .is_some_and(|t| t.to_ascii_lowercase().contains(q))
        })
        .collect()
}

/// v2 models `run` could use, as hardware-free rows.
pub fn list_v2(
    index: &RecipeIndexV2,
    filters: &ListFilters,
    version: &str,
    (repo, git_ref): (Option<&str>, Option<&str>),
) -> Vec<RecipeEntry> {
    let set = |f: &Option<String>| f.as_deref().is_some_and(|s| !s.trim().is_empty());
    // v2 rows have no hardware, backend or arch.
    if set(&filters.hardware) || set(&filters.backend) || set(&filters.arch) {
        return Vec::new();
    }
    let q = filters.model.as_deref().unwrap_or_default();
    let q = q.trim().to_ascii_lowercase();
    let hit = |t: &str| t.to_ascii_lowercase().contains(&q);
    index
        .models
        .iter()
        .filter(|(_, doc)| engine_runs_v2(doc, version))
        .filter(|(_, doc)| filters.include_retired || v2_status(doc) != "retired")
        .filter(|(id, doc)| hit(id) || doc["model"]["title"].as_str().is_some_and(hit))
        .filter(|(id, _)| v2_recipe_arg(id, repo, git_ref).is_some())
        .map(|(id, doc)| RecipeEntry {
            id: id.clone(),
            path: id.clone(),
            url: String::new(),
            model: id.clone(),
            hardware: String::new(),
            hardware_name: String::new(),
            count: 0,
            variant: String::new(),
            status: v2_status(doc).to_string(),
            updated_at: None,
            kindling: Some(serde_json::json!({ "title": doc["model"]["title"] })),
        })
        .collect()
}

/// Status of the default variant, else of the first.
fn v2_status(doc: &serde_json::Value) -> &str {
    let variants = doc["variants"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let default = variants.iter().find(|v| v["default"] == true);
    let status = default.or(variants.first()).map(|v| &v["status"]);
    status.and_then(|s| s.as_str()).unwrap_or("-")
}

pub fn find_recipe<'a>(index: &'a RecipeIndex, want: &str) -> Result<&'a RecipeEntry> {
    let key = want.trim().trim_end_matches('/');
    if let Some(hit) = index.recipes.iter().find(|r| r.id == key || r.path == key) {
        return Ok(hit);
    }
    let q = key.to_ascii_lowercase();
    let near: Vec<&str> = index
        .recipes
        .iter()
        .filter(|r| {
            r.id.to_ascii_lowercase().contains(&q)
                || r.path.to_ascii_lowercase().contains(&q)
                || (!r.model.is_empty() && q.contains(&r.model.to_ascii_lowercase()))
        })
        .map(|r| r.id.as_str())
        .take(8)
        .collect();
    if near.is_empty() {
        bail!("no recipe `{want}`. Run `kindling recipes list` to see available recipes.");
    }
    bail!(
        "no recipe `{want}`. Close matches:\n  {}\nRun `kindling recipes list` to see all recipes.",
        near.join("\n  ")
    );
}

/// Fetches the `recipe.toml` contents for an index entry.
pub async fn fetch_entry_recipe_toml(
    paths: &Paths,
    entry: &RecipeEntry,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<String> {
    let origin = RepoOrigin::parse(repo);
    let resolved_ref = resolve_ref(git_ref);
    let rel_path = format!("{}/recipe.toml", entry.path.trim_end_matches('/'));

    if let RepoOrigin::LocalDir(ref dir) = origin {
        if let Some(explicit_ref) = git_ref
            && let Ok(text) = run_git(&["show", &format!("{explicit_ref}:{rel_path}")], Some(dir))
        {
            return Ok(text);
        }
        let local_file = dir.join(&rel_path);
        return fs::read_to_string(&local_file)
            .with_context(|| format!("failed to read {}", local_file.display()));
    }

    let cache_file = paths.recipes_cache_dir().join(format!(
        "{}-{}.toml",
        origin.cache_key(&resolved_ref),
        entry.id
    ));
    if is_offline_mode() {
        return fs::read_to_string(&cache_file).with_context(|| {
            format!(
                "offline mode enabled and recipe `{}` is not cached at {}",
                entry.id,
                cache_file.display()
            )
        });
    }

    let client = build_recipes_http_client(&origin)?;
    let url = origin
        .raw_file_url(&resolved_ref, &rel_path)
        .context("cannot construct recipe.toml URL")?;

    let mut fetched = fetch_text_url(&client, &url).await;
    if fetched.is_err()
        && let RepoOrigin::HttpBase(ref base) = origin
    {
        let fallback_url = format!("{base}/{rel_path}");
        if let Ok(text) = fetch_text_url(&client, &fallback_url).await {
            fetched = Ok(text);
        }
    }

    match fetched {
        Ok(text) => {
            let _ = write_atomic(&cache_file, text.as_bytes(), false);
            Ok(text)
        }
        Err(err) => {
            if let Ok(cached) = fs::read_to_string(&cache_file) {
                return Ok(cached);
            }
            Err(err).with_context(|| {
                format!("failed to fetch recipe.toml for `{}` from {url}", entry.id)
            })
        }
    }
}

mod folder;
pub use folder::*;

#[derive(Debug, Clone)]
pub struct ResolvedRecipe {
    pub model_name: String,
    pub recipe_source: Option<String>,
    pub recipe_toml: String,
    pub entry: Option<RecipeEntry>,
}

/// Target: TOML path, dir, `owner/repo@<40-hex>`, or recipe ID.
pub async fn resolve_recipe_target(
    paths: &Paths,
    target: &str,
    served_name_override: Option<&str>,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<ResolvedRecipe> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        bail!("recipe or model target must not be empty");
    }

    let as_path = Path::new(trimmed);
    if as_path.is_file() {
        let recipe_toml = fs::read_to_string(as_path)
            .with_context(|| format!("failed to read recipe file {}", as_path.display()))?;
        let validated = validate_recipe(&recipe_toml)
            .map_err(|e| anyhow::anyhow!("invalid recipe {}: {e}", as_path.display()))?;
        let model_name = served_name_override
            .map(str::to_string)
            .or(validated.served_model_name)
            .or(validated.name)
            .unwrap_or_else(|| {
                sanitize_model_name(
                    as_path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("model"),
                )
            });
        return Ok(ResolvedRecipe {
            model_name,
            recipe_source: Some(trimmed.to_string()),
            recipe_toml,
            entry: None,
        });
    }

    if as_path.is_dir() {
        let recipe_file = as_path.join("recipe.toml");
        if !recipe_file.is_file() {
            bail!(
                "directory {} does not contain a recipe.toml file",
                as_path.display()
            );
        }
        let recipe_toml = fs::read_to_string(&recipe_file)
            .with_context(|| format!("failed to read {}", recipe_file.display()))?;
        let validated = validate_recipe(&recipe_toml)
            .map_err(|e| anyhow::anyhow!("invalid recipe {}: {e}", recipe_file.display()))?;
        let model_name = served_name_override
            .map(str::to_string)
            .or(validated.served_model_name)
            .or(validated.name)
            .unwrap_or_else(|| {
                sanitize_model_name(
                    as_path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("model"),
                )
            });
        return Ok(ResolvedRecipe {
            model_name,
            recipe_source: Some(trimmed.to_string()),
            recipe_toml,
            entry: None,
        });
    }

    if parse_pinned_hf_parts(trimmed).is_some() {
        let (model_name, recipe_toml) = synthesize_pinned_hf_recipe(trimmed, served_name_override)?;
        return Ok(ResolvedRecipe {
            model_name,
            recipe_source: Some(trimmed.to_string()),
            recipe_toml,
            entry: None,
        });
    }

    // Look up in recipes index.
    let index = fetch_index(paths, repo, git_ref).await?;
    let entry = find_recipe(&index, trimmed)?.clone();
    let recipe_toml = fetch_entry_recipe_toml(paths, &entry, repo, git_ref).await?;
    let validated = validate_recipe(&recipe_toml)
        .map_err(|e| anyhow::anyhow!("invalid recipe `{}`: {e}", entry.id))?;
    let model_name = served_name_override
        .map(str::to_string)
        .or(validated.served_model_name)
        .or(validated.name)
        .unwrap_or_else(|| sanitize_model_name(&entry.id));

    Ok(ResolvedRecipe {
        model_name,
        recipe_source: Some(entry.id.clone()),
        recipe_toml,
        entry: Some(entry),
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecipeSizeSummary {
    pub target: String,
    pub need_bytes: u64,
    pub fits: bool,
    pub headroom_bytes: i64,
    pub device_backend: String,
    pub device_total_bytes: u64,
    pub device_free_bytes: Option<u64>,
    pub host_total_bytes: u64,
    pub host_available_bytes: u64,
    pub raw: serde_json::Value,
}

/// `tesserax size` on a recipe file, directory or ID.
pub async fn run_recipe_size(
    paths: &Paths,
    tesserax_bin: &Path,
    target: &str,
    profile: Option<&str>,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<RecipeSizeSummary> {
    let resolved = resolve_recipe_target(paths, target, None, repo, git_ref).await?;

    let tmp_dir = std::env::temp_dir().join(format!(
        "kindling-size-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    fs::create_dir_all(&tmp_dir)?;
    let recipe_path = tmp_dir.join("recipe.toml");
    fs::write(&recipe_path, resolved.recipe_toml.as_bytes())?;

    let mut cmd = TokioCommand::new(tesserax_bin);
    cmd.arg("--recipe").arg(&tmp_dir);
    if let Some(p) = profile.filter(|s| !s.trim().is_empty()) {
        cmd.arg("--profile").arg(p);
    }
    cmd.arg("size");
    apply_tesserax_env(
        &mut cmd,
        paths,
        None,
        None,
        P2pEnv::from_paths(paths, false, false),
    );

    let output = cmd.output().await;
    let _ = fs::remove_dir_all(&tmp_dir);

    let output =
        output.with_context(|| format!("failed to run {} size", tesserax_bin.display()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "tesserax size exited with status {}: {}",
            output.status,
            stderr.trim()
        );
    }

    let stdout =
        String::from_utf8(output.stdout).context("tesserax size output was not valid UTF-8")?;
    let parsed: TesseraxSizeOutput = parse_size_json(&stdout)?;
    let raw_line = stdout
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("{}");
    let raw: serde_json::Value =
        serde_json::from_str(raw_line).unwrap_or_else(|_| serde_json::json!({}));

    Ok(RecipeSizeSummary {
        target: target.to_string(),
        need_bytes: parsed.need,
        fits: parsed.fits,
        headroom_bytes: parsed.headroom,
        device_backend: parsed.device.backend,
        device_total_bytes: parsed.device.total,
        device_free_bytes: parsed.device.free,
        host_total_bytes: parsed.host.total,
        host_available_bytes: parsed.host.available,
        raw,
    })
}

/// Validates a recipe TOML file (or `<dir>/recipe.toml`) using `recipe::validate_recipe`.
pub fn check_recipe_path(path: &Path) -> Result<crate::recipe::ValidatedRecipe> {
    let target = if path.is_dir() {
        path.join("recipe.toml")
    } else {
        path.to_path_buf()
    };
    let text = fs::read_to_string(&target)
        .with_context(|| format!("failed to read recipe file {}", target.display()))?;
    validate_recipe(&text).map_err(|e| anyhow::anyhow!("{e}"))
}

#[cfg(test)]
mod recipes_cli_test;

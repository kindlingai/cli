use crate::components::COMPONENT_TESSERAX;
use crate::doctor::format_bytes;
use crate::guard::{TesseraxSizeOutput, parse_size_json, probe_size};
use crate::local_state::{
    recipe_as_toml, sanitize_model_name, synthesize_hf_recipe, v2_recipe_json,
};
use crate::machine::{
    P2pEnv, V2Chosen, V2Pick, apply_base_env, apply_tesserax_env, p2p_env_from_paths, resolve_v2,
};
use crate::paths::{Paths, write_atomic};
use crate::proto::InstanceKnobs;
use crate::recipe::{
    is_json_recipe, is_valid_model_name, parse_pinned_hf_parts, pick_recipe, recipe_file_name,
    validate_recipe,
};
use crate::resolve_installed_tesserax_version;
use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::time::{Duration, SystemTime};
use tokio::process::Command as TokioCommand;

const DEFAULT_RECIPES_REPO: &str = "kindlingai/recipes";
const DEFAULT_RECIPES_REF: &str = "main";
const INDEX_V2_FILE: &str = "index.v2.json";
const OVERLAYS_V2_FILE: &str = "overlays.v2.json";
const INDEX_CACHE_TTL: Duration = Duration::from_secs(300);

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
            Self::LocalDir(dir) => is_git_dir(dir).then(|| format!("file://{}", dir.display())),
            Self::HttpBase(base) if base.ends_with(".git") => Some(base.clone()),
            Self::HttpBase(_) => None,
        }
    }

    pub fn is_default_github(&self) -> bool {
        matches!(
            self,
            Self::GitHub { owner, name } if format!("{owner}/{name}") == DEFAULT_RECIPES_REPO
        )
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

/// Loads `index.v2.json`, caching under `<state>/cache/recipes/`.
pub async fn fetch_index_v2(
    paths: &Paths,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<RecipeIndexV2> {
    if let Some(r) = git_ref
        && (r.starts_with('-') || r.contains('\0'))
    {
        bail!("invalid git ref `{r}`");
    }
    let origin = RepoOrigin::parse(repo);
    let resolved_ref = resolve_ref(git_ref);

    if let RepoOrigin::LocalDir(ref dir) = origin {
        let raw = if let Some(explicit_ref) = git_ref {
            if !is_git_dir(dir) {
                bail!(
                    "`--ref` requires a git repository (local directory {} is not a git repo)",
                    dir.display()
                );
            }
            run_git(
                &["show", &format!("{explicit_ref}:{INDEX_V2_FILE}")],
                Some(dir),
            )?
        } else {
            let direct = dir.join(INDEX_V2_FILE);
            if direct.is_file() {
                fs::read_to_string(&direct)
                    .with_context(|| format!("failed to read {}", direct.display()))?
            } else if is_git_dir(dir) {
                run_git(&["show", &format!("HEAD:{INDEX_V2_FILE}")], Some(dir))?
            } else {
                bail!("{} not found", direct.display());
            }
        };
        return parse_index_v2(&raw);
    }

    let cache_dir = writable_cache_dir(paths);
    let cache_name = format!("{}-{INDEX_V2_FILE}", origin.cache_key(&resolved_ref));
    let cache_file = cache_dir.as_ref().map(|d| d.join(&cache_name));

    if is_offline_mode() {
        let cached = read_offline_file(paths, &origin, &resolved_ref, INDEX_V2_FILE, &cache_name)
            .with_context(|| {
            format!(
                "offline mode enabled and no cached recipe index for `{}`",
                origin.cache_key(&resolved_ref)
            )
        })?;
        return parse_index_v2(&cached);
    }

    // TTL cache for remotes only, so localhost tests see updates.
    let use_ttl_cache = !matches!(origin, RepoOrigin::HttpBase(_));
    if use_ttl_cache
        && let Some(ref file) = cache_file
        && let Ok(meta) = fs::metadata(file)
        && let Ok(modified) = meta.modified()
        && SystemTime::now()
            .duration_since(modified)
            .is_ok_and(|age| age < INDEX_CACHE_TTL)
        && let Ok(raw) = fs::read_to_string(file)
        && let Ok(idx) = parse_index_v2(&raw)
    {
        return Ok(idx);
    }

    let client = build_recipes_http_client(&origin)?;
    let url = origin
        .raw_file_url(&resolved_ref, INDEX_V2_FILE)
        .with_context(|| format!("cannot build {INDEX_V2_FILE} URL"))?;

    let mut fetched = fetch_text_url(&client, &url).await;
    if fetched.is_err()
        && let RepoOrigin::HttpBase(ref base) = origin
    {
        let fallback_url = format!("{base}/{INDEX_V2_FILE}");
        if let Ok(text) = fetch_text_url(&client, &fallback_url).await {
            fetched = Ok(text);
        }
    }

    match fetched {
        Ok(raw) => {
            let index = parse_index_v2(&raw)?;
            if let Some(ref dir) = cache_dir {
                let _ = write_atomic(&dir.join(&cache_name), raw.as_bytes(), false);
                cache_overlays_v2(&client, &origin, &resolved_ref, dir).await;
            }
            Ok(index)
        }
        Err(err) => {
            // A 404 is authoritative, so drop any stale cache.
            if err.to_string().ends_with("status 404") {
                if let Some(ref file) = cache_file {
                    let _ = fs::remove_file(file);
                }
                return Err(err)
                    .with_context(|| format!("failed to fetch recipe index from {url}"));
            }
            if let Some(ref file) = cache_file
                && let Ok(cached) = fs::read_to_string(file)
                && let Ok(index) = parse_index_v2(&cached)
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

/// The repository's `index.v2.json`: model id to model document.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecipeIndexV2 {
    #[serde(default)]
    pub schema: String,
    #[serde(default)]
    pub models: BTreeMap<String, serde_json::Value>,
}

pub fn parse_index_v2(raw: &str) -> Result<RecipeIndexV2> {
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

/// Detects the installed tesserax binary's semver version.
pub async fn runtime_tesserax_version(paths: &Paths, bin: &Path) -> String {
    if bin.parent().and_then(Path::parent)
        == Some(paths.component_dir(COMPONENT_TESSERAX).as_path())
    {
        return resolve_installed_tesserax_version(paths, Some(bin));
    }

    // External and legacy binaries may predate download pin flags.
    let mut cmd = TokioCommand::new(bin);
    apply_base_env(cmd.as_std_mut(), paths.root());
    #[cfg(debug_assertions)]
    if let Ok(v) = std::env::var("FAKE_VERSION") {
        cmd.env("FAKE_VERSION", v);
    }
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Ok(Ok(output)) = tokio::time::timeout(Duration::from_secs(5), cmd.output()).await
        && output.status.success()
        && let Ok(text) = std::str::from_utf8(&output.stdout)
        && let Some(rest) = text.strip_prefix("tesserax ")
        && let Some(version) = rest.split_whitespace().next()
        && let version = version.strip_prefix('v').unwrap_or(version)
        && semver::Version::parse(version).is_ok()
    {
        return version.to_owned();
    }
    "unknown".to_owned()
}

/// Safe single-segment recipe slug, rejecting traversal and separators.
fn is_valid_id(id: &str) -> bool {
    is_safe_id(id)
}

fn has_recipe_ext(target: &str) -> bool {
    let low = target.to_ascii_lowercase();
    low.ends_with(".toml") || low.ends_with(".json")
}

fn is_local_recipe(path: &Path) -> bool {
    path.is_file()
        || (path.is_dir()
            && (path.join("model.json").is_file() || path.join("recipe.toml").is_file()))
}

/// Local v2 recipe directory (`<dir>/model.json` without `recipe.toml`).
fn local_v2_dir(target: &str) -> Option<PathBuf> {
    let p = Path::new(target.trim());
    (p.is_dir() && !p.join("recipe.toml").is_file() && p.join("model.json").is_file())
        .then(|| p.to_path_buf())
}

/// A git recipe address, which the engine fetches itself.
fn is_git_recipe(target: &str) -> bool {
    target.trim().starts_with("git+")
}

/// True for model IDs, `git+` addresses or local `model.json` folders.
pub fn is_v2_target(target: &str) -> bool {
    is_git_recipe(target) || local_v2_dir(target).is_some() || is_bare_id(target)
}

/// Bare catalog ID: safe slug, not a local recipe.
pub fn is_bare_id(target: &str) -> bool {
    let t = target.trim();
    is_valid_id(t) && !has_recipe_ext(t) && !is_local_recipe(Path::new(t))
}

/// The engine's `--recipe` argument for v2 model `id`.
async fn v2_recipe_arg(
    paths: &Paths,
    id: &str,
    doc: &serde_json::Value,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<(String, Option<std::sync::Arc<StagedDir>>)> {
    if !is_valid_id(id) {
        bail!("invalid recipe ID `{id}`");
    }
    let origin = RepoOrigin::parse(repo);
    let resolved_ref = resolve_ref(git_ref);
    match &origin {
        RepoOrigin::LocalDir(dir) => {
            if git_ref.is_some() {
                bail!(
                    "--ref is not supported when resolving v2 recipe `{id}` from local directory {}",
                    dir.display()
                );
            }
            let folder = dir.join(id);
            if !folder.join("model.json").is_file() {
                bail!(
                    "v2 recipe `{id}` is missing {}",
                    folder.join("model.json").display()
                );
            }
            Ok((folder.display().to_string(), None))
        }
        _ if origin.is_default_github() && !is_offline_mode() => {
            validate_v2_model(doc, id)?;
            Ok((format!("kindling:{id}@{resolved_ref}"), None))
        }
        _ => {
            let (staged, guard) = stage_v2_folder(paths, &origin, &resolved_ref, id, doc).await?;
            Ok((staged.display().to_string(), Some(guard)))
        }
    }
}

/// A v2 model the engine resolves, and its served name.
#[derive(Debug, Clone)]
pub struct V2Target {
    pub recipe: String,
    /// `None` takes the name from the resolved recipe.
    pub served_name: Option<String>,
    pub min_tesserax: String,
    pub variant_min_tesserax: BTreeMap<String, String>,
    _staged: Option<std::sync::Arc<StagedDir>>,
}

impl V2Target {
    pub fn min_tesserax_for(&self, variant: &str) -> String {
        self.variant_min_tesserax
            .get(variant)
            .cloned()
            .unwrap_or_else(|| self.min_tesserax.clone())
    }
}

/// Resolves a model ID, `git+` address or local `model.json` folder.
pub async fn v2_target(
    paths: &Paths,
    target: &str,
    (variant, repo, git_ref): (Option<&str>, Option<&str>, Option<&str>),
    version: &str,
) -> Result<V2Target> {
    let target = target.trim();
    if is_git_recipe(target) {
        if repo.is_some() || git_ref.is_some() {
            bail!(
                "`{target}` names its own repository: drop --repo and --ref, \
                 and put the commit, tag or branch after `#`"
            );
        }
        // The engine checks the version gates in the fetched files.
        check_v2_version(target, &serde_json::Value::Null, version, None)?;
        return Ok(V2Target {
            recipe: target.to_string(),
            served_name: None,
            min_tesserax: MIN_TESSERAX_V2.to_string(),
            variant_min_tesserax: BTreeMap::new(),
            _staged: None,
        });
    }
    if let Some(dir) = local_v2_dir(target) {
        let model_file = dir.join("model.json");
        let raw = fs::read_to_string(&model_file)
            .with_context(|| format!("failed to read {}", model_file.display()))?;
        let doc: serde_json::Value = serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse {}", model_file.display()))?;
        let id = doc["model"]["id"]
            .as_str()
            .or_else(|| dir.file_name().and_then(|s| s.to_str()))
            .unwrap_or(target);
        check_v2_version(id, &doc, version, variant)?;
        let (min_tesserax, variant_min_tesserax) = v2_min_tesserax_floors(&doc);
        let abs = fs::canonicalize(&dir).unwrap_or_else(|_| dir.clone());
        let served_name = [
            &doc["base"]["serve"]["served_model_name"],
            &doc["model"]["default_model_name"],
        ]
        .iter()
        .find_map(|v| v.as_str())
        .unwrap_or(id)
        .to_string();
        return Ok(V2Target {
            recipe: abs.display().to_string(),
            served_name: Some(served_name),
            min_tesserax,
            variant_min_tesserax,
            _staged: None,
        });
    }
    if !is_bare_id(target) {
        bail!("`{target}` is not a recipe model ID");
    }
    let index = fetch_index_v2(paths, repo, git_ref).await?;
    let (id, doc) = find_v2_model(&index, target)?;
    check_v2_version(id, doc, version, variant)?;
    let (min_tesserax, variant_min_tesserax) = v2_min_tesserax_floors(doc);
    let (recipe, staged) = v2_recipe_arg(paths, id, doc, repo, git_ref).await?;
    let served_name = [
        &doc["base"]["serve"]["served_model_name"],
        &doc["model"]["default_model_name"],
    ]
    .iter()
    .find_map(|v| v.as_str())
    .unwrap_or(id)
    .to_string();
    Ok(V2Target {
        recipe,
        served_name: Some(served_name),
        min_tesserax,
        variant_min_tesserax,
        _staged: staged,
    })
}

#[derive(Debug, Clone, Default)]
pub struct ListFilters {
    pub model: Option<String>,
    pub include_retired: bool,
}

/// One model entry listed from `index.v2.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct V2ListEntry {
    pub id: String,
    pub schema: u32,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_tesserax: Option<String>,
    #[serde(default)]
    pub variants: Vec<String>,
}

/// Filters v2 models from `index.v2.json`.
pub fn list_v2(index: &RecipeIndexV2, filters: &ListFilters) -> Vec<V2ListEntry> {
    let q = filters
        .model
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let hit = |t: &str| t.to_ascii_lowercase().contains(&q);
    index
        .models
        .iter()
        .filter(|(_, doc)| filters.include_retired || v2_status(doc) != "retired")
        .filter(|(id, doc)| {
            q.is_empty() || hit(id) || doc["model"]["title"].as_str().is_some_and(hit)
        })
        .map(|(id, doc)| V2ListEntry {
            id: id.clone(),
            schema: 2,
            status: v2_status(doc).to_string(),
            title: doc["model"]["title"].as_str().map(str::to_string),
            min_tesserax: doc["base"]["min_tesserax"].as_str().map(str::to_string),
            variants: v2_variants(doc),
        })
        .collect()
}

/// Finds model `want` in `index.v2.json`, suggesting close matches.
pub fn find_v2_model<'a>(
    index: &'a RecipeIndexV2,
    want: &str,
) -> Result<(&'a str, &'a serde_json::Value)> {
    let key = want.trim().trim_end_matches('/');
    if let Some((id, doc)) = index.models.get_key_value(key) {
        return Ok((id.as_str(), doc));
    }
    let q = key.to_ascii_lowercase();
    let near: Vec<&str> = index
        .models
        .keys()
        .filter(|id| {
            let low = id.to_ascii_lowercase();
            low.contains(&q) || q.contains(&low)
        })
        .map(String::as_str)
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

/// Status of the default variant, else of the first.
pub fn v2_status(doc: &serde_json::Value) -> &str {
    let variants = doc["variants"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let default = variants.iter().find(|v| v["default"] == true);
    let status = default.or(variants.first()).map(|v| &v["status"]);
    status.and_then(|s| s.as_str()).unwrap_or("-")
}

fn v2_variants(doc: &serde_json::Value) -> Vec<String> {
    doc["variants"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v["name"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

mod folder;
mod validate;
pub use folder::*;
use validate::*;

/// Target: local TOML file, directory, or `owner/repo@<40-hex>`.
pub fn resolve_recipe_target(
    target: &str,
    served_name_override: Option<&str>,
) -> Result<ResolvedRecipe> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        bail!("recipe or model target must not be empty");
    }

    let as_path = Path::new(trimmed);
    if as_path.is_file() {
        let text = fs::read_to_string(as_path)
            .with_context(|| format!("failed to read recipe file {}", as_path.display()))?;
        let validated = validate_recipe(&text)
            .map_err(|e| anyhow::anyhow!("invalid recipe {}: {e}", as_path.display()))?;
        let (recipe_toml, recipe_json) = recipe_texts(text)?;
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
            recipe_json,
            min_tesserax: None,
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
            recipe_json: None,
            min_tesserax: None,
        });
    }

    if parse_pinned_hf_parts(trimmed).is_some() {
        let (model_name, json) = synthesize_hf_recipe(trimmed, served_name_override)?;
        let (recipe_toml, recipe_json) = recipe_texts(json)?;
        return Ok(ResolvedRecipe {
            model_name,
            recipe_source: Some(trimmed.to_string()),
            recipe_toml,
            recipe_json,
            min_tesserax: None,
        });
    }

    bail!(
        "`{trimmed}` is not a recipe file, directory, or pinned Hugging Face spec (`owner/name@<sha>`)"
    );
}

/// Flattens an engine v2 pick. User knobs win.
pub fn finalize_v2_pick(
    target: &str,
    v2: &V2Target,
    pick: &V2Pick,
    knobs: &mut InstanceKnobs,
) -> Result<(ResolvedRecipe, V2Chosen)> {
    let chosen = pick.choice(target)?.clone();
    let recipe = chosen
        .recipe
        .as_ref()
        .context("engine returned an empty recipe")?;
    let json = v2_recipe_json(recipe, &chosen.variant)?;
    let validated = validate_recipe(&json)
        .map_err(|e| anyhow::anyhow!("invalid resolved v2 recipe `{target}`: {e}"))?;
    let (recipe_toml, recipe_json) = recipe_texts(json)?;
    // User knobs win over the engine's pick.
    knobs.max_model_len = knobs.max_model_len.or(chosen.max_model_len);
    knobs.slots = knobs.slots.or(chosen.slots);
    knobs.kv_cache_tokens = knobs.kv_cache_tokens.or(chosen.kv_cache_tokens);
    let model_name = knobs
        .served_model_name
        .clone()
        .or_else(|| v2.served_name.clone())
        .or(validated.served_model_name)
        .or(validated.name)
        .with_context(|| format!("recipe `{target}` has no name"))?;
    let resolved = ResolvedRecipe {
        model_name,
        recipe_source: Some(target.to_string()),
        recipe_toml,
        recipe_json,
        min_tesserax: Some(v2.min_tesserax_for(&chosen.variant)),
    };
    Ok((resolved, chosen))
}

/// Resolves a v2 target into a flat recipe.
pub(crate) async fn resolve_v2_recipe(
    paths: &Paths,
    tesserax_bin: &Path,
    target: &str,
    (variant, repo, git_ref): (Option<&str>, Option<&str>, Option<&str>),
    knobs: &mut InstanceKnobs,
    p2p: P2pEnv,
) -> Result<(ResolvedRecipe, V2Chosen)> {
    let version = runtime_tesserax_version(paths, tesserax_bin).await;
    let v2 = v2_target(paths, target, (variant, repo, git_ref), &version).await?;
    let pick = resolve_v2(
        tesserax_bin,
        paths,
        &v2.recipe,
        variant,
        knobs.slots,
        None,
        p2p,
    )
    .await?;
    finalize_v2_pick(target, &v2, &pick, knobs)
}

/// Warns when the estimate looks too big. Never refuses.
#[allow(clippy::too_many_arguments)]
pub async fn warn_fit(
    tesserax_bin: &Path,
    paths: &Paths,
    recipe_dir: &Path,
    profile: Option<&str>,
    knobs: &InstanceKnobs,
    memory_limit_bytes: Option<u64>,
    target: &str,
    p2p: P2pEnv,
) {
    let out = match probe_size(
        tesserax_bin,
        paths,
        recipe_dir,
        profile,
        knobs,
        memory_limit_bytes,
        p2p,
    )
    .await
    {
        Ok(out) => out,
        Err(err) => {
            eprintln!("warning: could not estimate memory for `{target}`: {err:#}");
            return;
        }
    };
    let over_budget = memory_limit_bytes.is_some_and(|b| out.need > b);
    let host_need = out.host_required_bytes();
    let host_short = (!out.device.integrated && host_need > 0)
        .then_some(out.host.available)
        .flatten()
        .filter(|&avail| host_need > avail);
    if out.fits && !over_budget && host_short.is_none() {
        return;
    }
    if let Some(avail) = host_short {
        eprintln!(
            "warning: `{target}` needs about {} of host RAM (PLE) but only {} of {} is available; \
             starting anyway.",
            format_bytes(host_need),
            format_bytes(avail),
            format_bytes(out.host.total),
        );
        return;
    }
    let limit = match memory_limit_bytes {
        Some(b) if over_budget => format!("the {} budget", format_bytes(b)),
        _ => format!(
            "{} of {} {} memory",
            format_bytes(out.device.free.unwrap_or(out.device.total)),
            format_bytes(out.device.total),
            out.device.backend
        ),
    };
    eprintln!(
        "warning: `{target}` needs about {} but only {limit} is available; starting anyway. \
         If it runs out of memory, pick another --variant, --profile or smaller knobs.",
        format_bytes(out.need)
    );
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

/// `tesserax size` on a recipe file, directory, or v2 ID.
pub async fn run_recipe_size(
    paths: &Paths,
    tesserax_bin: &Path,
    target: &str,
    (profile, variant): (Option<&str>, Option<&str>),
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<RecipeSizeSummary> {
    let p2p = p2p_env_from_paths(paths, false, false);
    let mut cmd = TokioCommand::new(tesserax_bin);
    let staged = StagedDir::create("size")?;
    let resolved = if is_v2_target(target) {
        if profile.is_some() {
            bail!("`{target}` is a v2 recipe: choose weights with --variant, not --profile");
        }
        let mut knobs = InstanceKnobs::default();
        resolve_v2_recipe(
            paths,
            tesserax_bin,
            target,
            (variant, repo, git_ref),
            &mut knobs,
            p2p,
        )
        .await?
        .0
    } else {
        if variant.is_some() {
            bail!("--variant applies to v2 recipes only, and `{target}` is not one");
        }
        resolve_recipe_target(target, None)?
    };
    crate::models_cli::check_p2p_required(&resolved.recipe_toml, p2p.p2p, target)?;
    let version = runtime_tesserax_version(paths, tesserax_bin).await;
    let (text, run_profile) = resolved.pick(profile.filter(|s| !s.trim().is_empty()), &version);
    fs::write(staged.path().join(recipe_file_name(text)), text.as_bytes())?;
    cmd.arg("--recipe").arg(staged.path());
    if let Some(p) = run_profile {
        cmd.arg("--profile").arg(p);
    }

    cmd.arg("size");
    apply_tesserax_env(&mut cmd, paths, None, None, p2p);
    cmd.env("TESSERA_RECIPES", paths.client_recipes_dir());

    let output = cmd
        .output()
        .await
        .with_context(|| format!("failed to run {} size", tesserax_bin.display()))?;
    drop(staged);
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
        host_available_bytes: parsed.host.available.unwrap_or(0),
        raw,
    })
}

/// Validates a v1 TOML file/dir or v2 model directory.
pub fn check_recipe_path(path: &Path) -> Result<crate::recipe::ValidatedRecipe> {
    let is_v2_file = path.is_file()
        && path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == "model.json");
    if is_v2_file
        || (path.is_dir()
            && !path.join("recipe.toml").is_file()
            && path.join("model.json").is_file())
    {
        return check_v2_recipe(path);
    }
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

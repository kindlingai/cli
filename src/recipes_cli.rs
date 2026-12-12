use crate::guard::{TesseraxSizeOutput, parse_size_json};
use crate::local_state::{sanitize_model_name, synthesize_pinned_hf_recipe};
use crate::machine::apply_tesserax_env;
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

pub const DEFAULT_RECIPES_REPO: &str = "kindlingai/recipes";
pub const DEFAULT_RECIPES_REF: &str = "main";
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

    /// GPU architecture the recipe was tuned for (`tessera.arch`, e.g. `sm_120`, or a trailing-`*` glob).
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

    /// Whether this recipe may run on a device of `device_arch`. A recipe that declares no
    /// `tessera.arch` is arch-agnostic; one that does only matches its own architecture, so a
    /// Blackwell-only `sm_120` recipe never lands on an `sm_86` or `sm_89` card.
    pub fn matches_arch(&self, device_arch: &str) -> bool {
        let Some(want) = self.arch() else {
            return true;
        };
        let (want, have) = (want.to_ascii_lowercase(), device_arch.to_ascii_lowercase());
        match want.strip_suffix('*') {
            Some(prefix) => have.starts_with(prefix),
            None => want == have,
        }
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
pub enum RepoOrigin {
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

    pub fn raw_index_url(&self, git_ref: &str) -> Option<String> {
        match self {
            Self::GitHub { owner, name } => Some(format!(
                "https://raw.githubusercontent.com/{owner}/{name}/{git_ref}/index.json"
            )),
            Self::HttpBase(base) => Some(format!("{base}/{git_ref}/index.json")),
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

pub fn resolve_ref(explicit: Option<&str>) -> String {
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

/// Loads `index.json` from the configured recipe repository, caching it under
/// `<state>/cache/recipes/`.
pub async fn fetch_index(
    paths: &Paths,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<RecipeIndex> {
    let origin = RepoOrigin::parse(repo);
    let resolved_ref = resolve_ref(git_ref);

    if let RepoOrigin::LocalDir(ref dir) = origin {
        let raw = if let Some(explicit_ref) = git_ref {
            run_git(&["show", &format!("{explicit_ref}:index.json")], Some(dir)).or_else(|_| {
                fs::read_to_string(dir.join("index.json"))
                    .context("failed to read local index.json")
            })?
        } else {
            let direct = dir.join("index.json");
            if direct.is_file() {
                fs::read_to_string(&direct)
                    .with_context(|| format!("failed to read {}", direct.display()))?
            } else {
                run_git(&["show", "HEAD:index.json"], Some(dir))?
            }
        };
        return parse_index(&raw);
    }

    let cache_dir = paths.recipes_cache_dir();
    let cache_file = cache_dir.join(format!("{}-index.json", origin.cache_key(&resolved_ref)));

    if is_offline_mode() {
        let cached = fs::read_to_string(&cache_file).with_context(|| {
            format!(
                "offline mode enabled and no cached recipe index at {}",
                cache_file.display()
            )
        })?;
        return parse_index(&cached);
    }

    // Use fresh cache for GitHub default remote within TTL (skip TTL short-circuit for
    // localhost HTTP servers so tests always observe updates immediately).
    let use_ttl_cache = !matches!(origin, RepoOrigin::HttpBase(_));
    if use_ttl_cache
        && let Ok(meta) = fs::metadata(&cache_file)
        && let Ok(modified) = meta.modified()
        && SystemTime::now()
            .duration_since(modified)
            .is_ok_and(|age| age < INDEX_CACHE_TTL)
        && let Ok(raw) = fs::read_to_string(&cache_file)
        && let Ok(idx) = parse_index(&raw)
    {
        return Ok(idx);
    }

    let client = build_recipes_http_client(&origin)?;
    let url = origin
        .raw_index_url(&resolved_ref)
        .context("cannot build index.json URL")?;

    let mut fetched = fetch_text_url(&client, &url).await;
    if fetched.is_err()
        && let RepoOrigin::HttpBase(ref base) = origin
    {
        let fallback_url = format!("{base}/index.json");
        if let Ok(text) = fetch_text_url(&client, &fallback_url).await {
            fetched = Ok(text);
        }
    }

    match fetched {
        Ok(raw) => {
            let index = parse_index(&raw)?;
            let _ = write_atomic(&cache_file, raw.as_bytes(), false);
            Ok(index)
        }
        Err(err) => {
            if let Ok(cached) = fs::read_to_string(&cache_file)
                && let Ok(index) = parse_index(&cached)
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

#[derive(Debug, Clone, Default)]
pub struct ListFilters {
    pub hardware: Option<String>,
    pub backend: Option<String>,
    pub model: Option<String>,
    /// Device architecture to auto-select for: keeps recipes that run on it and drops
    /// `tessera.auto_select = false` recipes.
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

#[derive(Debug, Clone)]
pub struct FetchResult {
    pub entry: RecipeEntry,
    pub dest_dir: PathBuf,
    pub copied_env: bool,
}

/// Fetches a recipe folder into `out_dir` (default `./<id>`), matching `@kindlingai/recipe`
/// parity including `--history`, `--ref`, `--repo`, and `.env.example` -> `.env` copy.
pub async fn fetch_recipe_folder(
    paths: &Paths,
    target: &str,
    out_dir: Option<PathBuf>,
    history: bool,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<FetchResult> {
    let origin = RepoOrigin::parse(repo);
    let resolved_ref = resolve_ref(git_ref);
    let index = fetch_index(paths, repo, git_ref).await?;
    let entry = find_recipe(&index, target)?.clone();

    let dest = match out_dir {
        Some(p) => p,
        None => PathBuf::from(&entry.id),
    };
    let dest_abs = if dest.is_absolute() {
        dest
    } else {
        std::env::current_dir()?.join(dest)
    };
    ensure_empty_target(&dest_abs)?;

    if entry.status == "retired" {
        eprintln!(
            "kindling: {} is retired: it is kept for reference and no longer maintained",
            entry.id
        );
    }

    if entry.status == "external"
        && let Some((ext_repo, ext_ref)) = entry.external_source()
    {
        let mut args = vec!["clone", "--quiet", "--recurse-submodules"];
        if !history {
            args.push("--depth");
            args.push("1");
            args.push("--shallow-submodules");
        }
        if let Some(r) = ext_ref {
            args.push("--branch");
            args.push(r);
        }
        let url = format!("https://github.com/{ext_repo}.git");
        args.push(&url);
        let dest_str = dest_abs.to_string_lossy().into_owned();
        args.push(&dest_str);
        run_git(&args, None)?;
    } else if let Some(git_url) = origin.git_url() {
        if history {
            fetch_folder_with_history(&git_url, git_ref, &entry, &dest_abs)?;
        } else {
            fetch_folder_sparse_git(&git_url, git_ref, &entry, &dest_abs)?;
        }
    } else {
        if history {
            bail!(
                "`--history` requires a git repository URL or local git path (got HTTP base `{}`)",
                repo.unwrap_or_default()
            );
        }
        fetch_folder_via_http(paths, &origin, &resolved_ref, &entry, &dest_abs).await?;
    }

    let copied_env = copy_env_example(&dest_abs)?;

    Ok(FetchResult {
        entry,
        dest_dir: dest_abs,
        copied_env,
    })
}

fn ensure_empty_target(dest: &Path) -> Result<()> {
    if dest.exists() {
        let mut entries =
            fs::read_dir(dest).with_context(|| format!("failed to inspect {}", dest.display()))?;
        if entries.next().is_some() {
            bail!("{} already exists and is not empty", dest.display());
        }
    }
    Ok(())
}

fn copy_env_example(dest: &Path) -> Result<bool> {
    let example = dest.join(".env.example");
    let env = dest.join(".env");
    if example.is_file() && !env.exists() {
        fs::copy(&example, &env).with_context(|| {
            format!("failed to copy {} to {}", example.display(), env.display())
        })?;
        return Ok(true);
    }
    Ok(false)
}

async fn fetch_folder_via_http(
    paths: &Paths,
    origin: &RepoOrigin,
    resolved_ref: &str,
    entry: &RecipeEntry,
    dest: &Path,
) -> Result<()> {
    let recipe_toml = fetch_entry_recipe_toml(
        paths,
        entry,
        Some(&origin_to_arg(origin)),
        Some(resolved_ref),
    )
    .await?;
    fs::create_dir_all(dest)
        .with_context(|| format!("failed to create directory {}", dest.display()))?;
    fs::write(dest.join("recipe.toml"), recipe_toml.as_bytes())
        .with_context(|| format!("failed to write {}", dest.join("recipe.toml").display()))?;

    let client = build_recipes_http_client(origin)?;
    for optional_file in ["README.md", ".env.example", "kindling.json"] {
        let rel = format!("{}/{optional_file}", entry.path.trim_end_matches('/'));
        if let Some(url) = origin.raw_file_url(resolved_ref, &rel) {
            if let Ok(content) = fetch_text_url(&client, &url).await {
                let _ = fs::write(dest.join(optional_file), content.as_bytes());
            } else if let RepoOrigin::HttpBase(base) = origin {
                let fallback = format!("{base}/{rel}");
                if let Ok(content) = fetch_text_url(&client, &fallback).await {
                    let _ = fs::write(dest.join(optional_file), content.as_bytes());
                }
            }
        }
    }
    Ok(())
}

fn origin_to_arg(origin: &RepoOrigin) -> String {
    match origin {
        RepoOrigin::GitHub { owner, name } => format!("{owner}/{name}"),
        RepoOrigin::HttpBase(base) => base.clone(),
        RepoOrigin::LocalDir(dir) => dir.display().to_string(),
    }
}

fn make_scratch_dir(parent: &Path) -> Result<PathBuf> {
    fs::create_dir_all(parent)
        .with_context(|| format!("failed to create directory {}", parent.display()))?;
    let nonce: u64 = rand::random();
    let dir = parent.join(format!(
        ".kindling-recipe-{}-{nonce:016x}",
        std::process::id()
    ));
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn fetch_folder_sparse_git(
    repo_url: &str,
    git_ref: Option<&str>,
    entry: &RecipeEntry,
    dest: &Path,
) -> Result<()> {
    let parent = dest.parent().unwrap_or_else(|| Path::new("."));
    let tmp = make_scratch_dir(parent)?;
    let res = (|| -> Result<()> {
        let clone_dir = tmp.join("clone");
        let clone_str = clone_dir.to_string_lossy().into_owned();
        run_git(
            &[
                "clone",
                "--quiet",
                "--depth",
                "1",
                "--filter=blob:none",
                "--no-checkout",
                repo_url,
                &clone_str,
            ],
            None,
        )?;
        let rev = if let Some(r) = git_ref {
            run_git(
                &[
                    "fetch",
                    "--quiet",
                    "--depth",
                    "1",
                    "--filter=blob:none",
                    "origin",
                    r,
                ],
                Some(&clone_dir),
            )?;
            run_git(&["rev-parse", "FETCH_HEAD"], Some(&clone_dir))?
                .trim()
                .to_string()
        } else {
            "HEAD".to_string()
        };
        let pattern = format!("/{}/", entry.path.trim_matches('/'));
        run_git(
            &["sparse-checkout", "set", "--no-cone", &pattern],
            Some(&clone_dir),
        )?;
        run_git(&["checkout", "--quiet", &rev], Some(&clone_dir))?;
        if dest.exists() {
            fs::remove_dir_all(dest)?;
        }
        let src = clone_dir.join(&entry.path);
        fs::rename(&src, dest).with_context(|| {
            format!(
                "failed to move fetched recipe {} to {}",
                src.display(),
                dest.display()
            )
        })?;
        Ok(())
    })();
    let _ = fs::remove_dir_all(&tmp);
    res
}

fn fetch_folder_with_history(
    repo_url: &str,
    git_ref: Option<&str>,
    entry: &RecipeEntry,
    dest: &Path,
) -> Result<()> {
    let parent = dest.parent().unwrap_or_else(|| Path::new("."));
    let tmp = make_scratch_dir(parent)?;
    let res = (|| -> Result<()> {
        let bare_dir = tmp.join("history.git");
        let bare_str = bare_dir.to_string_lossy().into_owned();
        run_git(&["clone", "--quiet", "--bare", repo_url, &bare_str], None)?;
        let rev = if let Some(r) = git_ref {
            run_git(&["fetch", "--quiet", "origin", r], Some(&bare_dir))?;
            "FETCH_HEAD"
        } else {
            "HEAD"
        };
        run_git(
            &["branch", "--quiet", "--force", "recipe", rev],
            Some(&bare_dir),
        )?;

        let log_out = run_git(
            &["log", "--format=%H %P%x09%s", "recipe", "--", &entry.path],
            Some(&bare_dir),
        )?;
        let expected_suffix = format!(" into {}/", entry.path.trim_end_matches('/'));
        let moved_parent = log_out.lines().find_map(|line| {
            let (hashes, subject) = line.split_once('\t')?;
            if subject.starts_with("Move ") && subject.ends_with(&expected_suffix) {
                hashes.split_whitespace().nth(1).map(str::to_string)
            } else {
                None
            }
        });

        run_git_with_env(
            &[
                "filter-branch",
                "--subdirectory-filter",
                &entry.path,
                "--",
                "recipe",
            ],
            Some(&bare_dir),
            &[("FILTER_BRANCH_SQUELCH_WARNING", "1")],
        )?;

        if let Some(parent_sha) = moved_parent {
            let roots_raw = run_git(&["rev-list", "--max-parents=0", "recipe"], Some(&bare_dir))?;
            let roots: Vec<&str> = roots_raw
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect();
            if roots.len() == 1 {
                run_git(
                    &["replace", "--graft", roots[0], &parent_sha],
                    Some(&bare_dir),
                )?;
                let exclude = format!("^{parent_sha}");
                run_git_with_env(
                    &["filter-branch", "--force", "--", "recipe", &exclude],
                    Some(&bare_dir),
                    &[("FILTER_BRANCH_SQUELCH_WARNING", "1")],
                )?;
            }
        }

        let dest_str = dest.to_string_lossy().into_owned();
        run_git(
            &[
                "clone",
                "--quiet",
                "--no-local",
                "--single-branch",
                "--branch",
                "recipe",
                &bare_str,
                &dest_str,
            ],
            None,
        )?;
        run_git(&["branch", "--quiet", "-m", "recipe", "main"], Some(dest))?;
        run_git(&["remote", "remove", "origin"], Some(dest))?;

        let prefix = format!("refs/tags/{}/", entry.id);
        let refs_out = run_git(
            &["for-each-ref", "--format=%(objectname) %(refname)", &prefix],
            Some(dest),
        )?;
        for line in refs_out.lines() {
            let mut parts = line.split_whitespace();
            let (Some(sha), Some(full_ref)) = (parts.next(), parts.next()) else {
                continue;
            };
            if let Some(short) = full_ref.strip_prefix(&prefix) {
                let new_ref = format!("refs/tags/{short}");
                run_git(&["update-ref", &new_ref, sha], Some(dest))?;
                run_git(&["update-ref", "-d", full_ref], Some(dest))?;
            }
        }

        let exclude_file = dest.join(".git/info/exclude");
        if exclude_file.exists() {
            let mut existing = fs::read_to_string(&exclude_file).unwrap_or_default();
            if !existing.ends_with('\n') && !existing.is_empty() {
                existing.push('\n');
            }
            existing.push_str(".env\n");
            let _ = fs::write(&exclude_file, existing);
        }
        Ok(())
    })();
    let _ = fs::remove_dir_all(&tmp);
    res
}

fn run_git(args: &[&str], cwd: Option<&Path>) -> Result<String> {
    run_git_with_env(args, cwd, &[])
}

fn run_git_with_env(args: &[&str], cwd: Option<&Path>, env: &[(&str, &str)]) -> Result<String> {
    let mut cmd = StdCommand::new("git");
    cmd.args(args);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    let output = cmd.output().map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            anyhow::anyhow!("git is not installed (https://git-scm.com/downloads)")
        } else {
            anyhow::anyhow!("failed to execute git: {err}")
        }
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let msg = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        bail!("git {} failed: {msg}", args.join(" "));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[derive(Debug, Clone)]
pub struct ResolvedRecipe {
    pub model_name: String,
    pub recipe_source: Option<String>,
    pub recipe_toml: String,
    pub entry: Option<RecipeEntry>,
}

/// Resolves a CLI target (`<path-to-toml>`, `<recipe-dir>`, `<owner/repo@40-hex>`,
/// or `<recipe-id>`) into validated `recipe.toml` text and a clean `model_name`.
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

/// Runs `tesserax --recipe <dir> size` on a local recipe file/directory or recipe ID.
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
    apply_tesserax_env(&mut cmd, paths, None, None);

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
mod tests {
    use super::*;
    use crate::paths::InstallMode;
    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(|req: Request<Incoming>| async move {
                        let path = req.uri().path();
                        let resp = match path {
                            "/main/index.json" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(MOCK_INDEX_JSON)))
                                .unwrap(),
                            "/main/demo/rtx-5090/1x/exlr8/recipe.toml" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(MOCK_RECIPE_TOML)))
                                .unwrap(),
                            "/main/demo/rtx-5090/1x/exlr8/.env.example" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from("PORT=8080\n")))
                                .unwrap(),
                            "/main/demo/rtx-5090/1x/exlr8/README.md" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from("# Demo Recipe\n")))
                                .unwrap(),
                            _ => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::from("not found")))
                                .unwrap(),
                        };
                        Ok::<_, Infallible>(resp)
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        (format!("http://127.0.0.1:{port}"), handle)
    }

    const MOCK_INDEX_JSON: &str = r#"{
  "version": 1,
  "repo": "kindlingai/recipes",
  "hardware": {
    "rtx-5090": { "name": "RTX 5090", "unit": "GPU", "aliases": ["GeForce RTX 5090"] },
    "mac-mini-m4": { "name": "Mac mini (M4)", "unit": "Mac", "aliases": ["Apple M4"] }
  },
  "recipes": [
    {
      "id": "demo-rtx-5090",
      "path": "demo/rtx-5090/1x/exlr8",
      "url": "https://github.com/kindlingai/recipes/tree/main/demo/rtx-5090/1x/exlr8",
      "model": "demo",
      "hardware": "rtx-5090",
      "hardware_name": "RTX 5090",
      "count": 1,
      "variant": "exlr8",
      "status": "stable",
      "kindling": {
        "title": "Demo Model",
        "variant": "EXLR8",
        "tessera": { "backend": "cuda", "arch": "sm_120" }
      }
    },
    {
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
    },
    {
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
    }
  ]
}"#;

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
    async fn recipes_list_show_fetch_and_check_against_mock_http_server() {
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

        // Arch-aware selection keeps Blackwell-only recipes off older cards and honors
        // `auto_select = false` for explicit-only variants.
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
        let resolved =
            resolve_recipe_target(&paths, "demo-rtx-5090", None, Some(&url), Some("main"))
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
}

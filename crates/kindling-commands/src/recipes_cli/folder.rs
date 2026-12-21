use super::*;

#[derive(Debug, Clone)]
pub struct FetchResult {
    pub id: String,
    pub title: Option<String>,
    pub status: String,
    pub dest_dir: PathBuf,
    pub copied_env: bool,
}

/// Fetches a v2 model folder from the recipes repository.
pub async fn fetch_recipe_folder(
    paths: &Paths,
    target: &str,
    out_dir: Option<PathBuf>,
    history: bool,
    repo: Option<&str>,
    git_ref: Option<&str>,
) -> Result<FetchResult> {
    let clean_target = target.trim().trim_end_matches('/');
    if !is_valid_id(clean_target) {
        bail!("invalid recipe ID `{target}`");
    }
    if let Some(r) = git_ref
        && (r.starts_with('-') || r.contains('\0'))
    {
        bail!("invalid git ref `{r}`");
    }
    let origin = RepoOrigin::parse(repo);
    let resolved_ref = resolve_ref(git_ref);
    let index = fetch_index_v2(paths, repo, git_ref).await?;
    let (id, doc) = find_v2_model(&index, clean_target)?;
    if !is_valid_id(id) {
        bail!("invalid recipe ID `{id}` in index.v2.json");
    }
    let id = id.to_string();
    let title = doc["model"]["title"].as_str().map(str::to_string);
    let status = v2_status(doc).to_string();

    // Default destination is `./<id>`.
    let dest = match out_dir {
        Some(p) => p,
        None => PathBuf::from(&id),
    };
    let dest_abs = if dest.is_absolute() {
        dest
    } else {
        std::env::current_dir()?.join(dest)
    };
    let dest_canon = ensure_safe_dest(&dest_abs)?;

    if status == "retired" {
        eprintln!("kindling: {id} is retired: it is kept for reference and no longer maintained");
    }

    if let RepoOrigin::LocalDir(ref dir) = origin
        && !is_git_dir(dir)
    {
        if history {
            bail!(
                "`--history` requires a git repository (local directory {} is not a git repo)",
                dir.display()
            );
        }
        if git_ref.is_some() {
            bail!(
                "`--ref` requires a git repository (local directory {} is not a git repo)",
                dir.display()
            );
        }
        copy_local_dir(dir, &dir.join(&id), &dest_abs, &dest_canon)?;
    } else if !matches!(origin, RepoOrigin::LocalDir(_)) && is_offline_mode() {
        if history {
            bail!("`--history` is not available in offline mode (`KINDLING_OFFLINE=1`)");
        }
        materialize_offline_folder(paths, &origin, &resolved_ref, &id, doc, &dest_abs)?;
    } else if let Some(git_url) = origin.git_url() {
        if let RepoOrigin::LocalDir(ref dir) = origin {
            let canon_root = fs::canonicalize(dir)
                .with_context(|| format!("failed to canonicalize {}", dir.display()))?;
            check_no_overlap(&canon_root, &dest_canon, dir, &dest_abs)?;
        }
        if history {
            fetch_folder_with_history(&git_url, git_ref, &id, &dest_abs)?;
        } else {
            fetch_folder_sparse_git(&git_url, git_ref, &id, &dest_abs)?;
        }
    } else {
        if history {
            bail!(
                "`--history` requires a git repository URL or local git path (got HTTP base `{}`)",
                repo.unwrap_or_default()
            );
        }
        fetch_folder_via_http(&origin, &resolved_ref, &id, doc, &dest_abs).await?;
    }

    let copied_env = copy_env_example(&dest_abs)?;

    Ok(FetchResult {
        id,
        title,
        status,
        dest_dir: dest_abs,
        copied_env,
    })
}

pub(super) fn is_git_dir(dir: &Path) -> bool {
    dir.join(".git").exists() || (dir.join("HEAD").is_file() && dir.join("objects").is_dir())
}

fn copy_local_dir(repo_root: &Path, src: &Path, dest: &Path, dest_canon: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(src)
        .with_context(|| format!("recipe folder {} not found", src.display()))?;
    if meta.file_type().is_symlink() {
        bail!("recipe folder {} must not be a symlink", src.display());
    }
    if !meta.is_dir() {
        bail!("recipe folder {} not found", src.display());
    }
    let root_canon = fs::canonicalize(repo_root)
        .with_context(|| format!("failed to canonicalize {}", repo_root.display()))?;
    let src_canon = fs::canonicalize(src)
        .with_context(|| format!("failed to canonicalize {}", src.display()))?;
    if !src_canon.starts_with(&root_canon) {
        bail!(
            "recipe folder {} escapes repository {}",
            src.display(),
            repo_root.display()
        );
    }
    check_no_overlap(&src_canon, dest_canon, src, dest)?;
    copy_dir_tree(&src_canon, dest)
}

fn copy_dir_tree(src: &Path, dest: &Path) -> Result<()> {
    fs::create_dir_all(dest)
        .with_context(|| format!("failed to create directory {}", dest.display()))?;
    for entry in
        fs::read_dir(src).with_context(|| format!("failed to read directory {}", src.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        if name == ".git" {
            continue;
        }
        let from = entry.path();
        let to = dest.join(name);
        let ftype = entry.file_type()?;
        if ftype.is_symlink() {
            continue;
        }
        if ftype.is_dir() {
            copy_dir_tree(&from, &to)?;
        } else if ftype.is_file() {
            fs::copy(&from, &to).with_context(|| {
                format!("failed to copy {} to {}", from.display(), to.display())
            })?;
        }
    }
    Ok(())
}

pub(super) fn first_writable_dir(candidates: &[PathBuf]) -> Option<PathBuf> {
    candidates.iter().find(|dir| is_dir_writable(dir)).cloned()
}

pub(super) fn writable_cache_dir(paths: &Paths) -> Option<PathBuf> {
    first_writable_dir(&[
        paths.recipes_cache_dir(),
        paths.client_recipes_dir().join("cache"),
    ])
}

fn is_dir_writable(dir: &Path) -> bool {
    if fs::create_dir_all(dir).is_err() {
        return false;
    }
    let probe = dir.join(format!(
        ".kindling-cache-probe-{}-{:08x}",
        std::process::id(),
        rand::random::<u32>()
    ));
    let ok = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .is_ok();
    let _ = fs::remove_file(&probe);
    ok
}

fn tessera_cache_roots(paths: &Paths) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if let Some(env_dir) = std::env::var_os("TESSERA_RECIPES").filter(|v| !v.is_empty()) {
        roots.push(PathBuf::from(env_dir));
    }
    roots.push(paths.recipes_dir());
    let client = paths.client_recipes_dir();
    if !roots.contains(&client) {
        roots.push(client);
    }
    roots
}

pub(super) fn read_offline_file(
    paths: &Paths,
    origin: &RepoOrigin,
    resolved_ref: &str,
    file_name: &str,
    cache_name: &str,
) -> Option<String> {
    let mut candidates = vec![
        paths.recipes_cache_dir().join(cache_name),
        paths.client_recipes_dir().join("cache").join(cache_name),
    ];
    if origin.is_default_github() && is_safe_ref(resolved_ref) {
        for root in tessera_cache_roots(paths) {
            candidates.push(root.join("kindling").join(resolved_ref).join(file_name));
        }
    }
    candidates
        .into_iter()
        .find_map(|p| fs::read_to_string(p).ok())
}

fn extract_overlay_entry(raw: &str, id: &str) -> Option<String> {
    let doc: serde_json::Value = serde_json::from_str(raw).ok()?;
    let entry = doc.get("overlays")?.get(id)?.as_object()?;
    serde_json::to_string_pretty(&serde_json::Value::Object(entry.clone())).ok()
}

/// Best-effort caches `overlays.v2.json` alongside `index.v2.json`.
pub(super) async fn cache_overlays_v2(
    client: &Client,
    origin: &RepoOrigin,
    resolved_ref: &str,
    cache_dir: &Path,
) {
    let Some(url) = origin.raw_file_url(resolved_ref, OVERLAYS_V2_FILE) else {
        return;
    };
    let cache_file = cache_dir.join(format!(
        "{}-{OVERLAYS_V2_FILE}",
        origin.cache_key(resolved_ref)
    ));
    let fetched = match fetch_text_url(client, &url).await {
        Ok(text) => Ok(text),
        Err(err) => {
            if let RepoOrigin::HttpBase(base) = origin {
                fetch_text_url(client, &format!("{base}/{OVERLAYS_V2_FILE}")).await
            } else {
                Err(err)
            }
        }
    };
    match fetched {
        Ok(text) => {
            let _ = write_atomic(&cache_file, text.as_bytes(), false);
        }
        Err(err) if err.to_string().ends_with("status 404") => {
            let _ = fs::remove_file(&cache_file);
        }
        Err(_) => {}
    }
}

fn materialize_offline_folder(
    paths: &Paths,
    origin: &RepoOrigin,
    resolved_ref: &str,
    id: &str,
    doc: &serde_json::Value,
    dest: &Path,
) -> Result<()> {
    fs::create_dir_all(dest)
        .with_context(|| format!("failed to create directory {}", dest.display()))?;
    let model_json = serde_json::to_string_pretty(doc)?;
    fs::write(dest.join("model.json"), model_json.as_bytes())
        .with_context(|| format!("failed to write {}", dest.join("model.json").display()))?;
    let cache_name = format!("{}-{OVERLAYS_V2_FILE}", origin.cache_key(resolved_ref));
    if let Some(raw) = read_offline_file(paths, origin, resolved_ref, OVERLAYS_V2_FILE, &cache_name)
        && let Some(ov_text) = extract_overlay_entry(&raw, id)
    {
        fs::write(dest.join("overlays.json"), ov_text.as_bytes())
            .with_context(|| format!("failed to write {}", dest.join("overlays.json").display()))?;
    }
    Ok(())
}

pub(super) async fn stage_v2_folder(
    paths: &Paths,
    origin: &RepoOrigin,
    resolved_ref: &str,
    id: &str,
    doc: &serde_json::Value,
) -> Result<(PathBuf, std::sync::Arc<StagedDir>)> {
    if !is_valid_id(id) {
        bail!("invalid recipe ID `{id}`");
    }
    validate_v2_model(doc, id)?;
    let cache_root = writable_cache_dir(paths);
    let overlay = load_v2_overlay(paths, origin, resolved_ref, id, cache_root.as_deref()).await?;
    if let Some(ref ov_text) = overlay {
        let ov_doc: serde_json::Value = serde_json::from_str(ov_text)
            .with_context(|| format!("invalid JSON in overlay for `{id}`"))?;
        validate_v2_overlay(&ov_doc, &format!("{id}/overlays.json"))?;
    }

    let staged = StagedDir::create("v2")?;
    let dest = staged.path().join(id);
    fs::create_dir(&dest)
        .with_context(|| format!("failed to create directory {}", dest.display()))?;
    let model_json = serde_json::to_string_pretty(doc)?;
    fs::write(dest.join("model.json"), model_json.as_bytes())
        .with_context(|| format!("failed to write {}", dest.join("model.json").display()))?;
    if let Some(ov_text) = overlay {
        fs::write(dest.join("overlays.json"), ov_text.as_bytes())
            .with_context(|| format!("failed to write {}", dest.join("overlays.json").display()))?;
    }
    Ok((dest, std::sync::Arc::new(staged)))
}

async fn load_v2_overlay(
    paths: &Paths,
    origin: &RepoOrigin,
    resolved_ref: &str,
    id: &str,
    cache_root: Option<&Path>,
) -> Result<Option<String>> {
    let cache_name = format!("{}-{OVERLAYS_V2_FILE}", origin.cache_key(resolved_ref));
    let raw = if is_offline_mode() {
        read_offline_file(paths, origin, resolved_ref, OVERLAYS_V2_FILE, &cache_name)
    } else {
        let client = build_recipes_http_client(origin)?;
        let Some(url) = origin.raw_file_url(resolved_ref, OVERLAYS_V2_FILE) else {
            return Ok(None);
        };
        let fetched = match fetch_text_url(&client, &url).await {
            Ok(text) => Ok(text),
            Err(err) => {
                if let RepoOrigin::HttpBase(base) = origin {
                    fetch_text_url(&client, &format!("{base}/{OVERLAYS_V2_FILE}")).await
                } else {
                    Err(err)
                }
            }
        };
        match fetched {
            Ok(text) => {
                if let Some(dir) = cache_root {
                    let _ = write_atomic(&dir.join(&cache_name), text.as_bytes(), false);
                }
                Some(text)
            }
            Err(_) => {
                if let Some(direct) =
                    fetch_optional_file(&client, origin, resolved_ref, id, "overlays.json").await
                {
                    return Ok(Some(direct));
                }
                read_offline_file(paths, origin, resolved_ref, OVERLAYS_V2_FILE, &cache_name)
            }
        }
    };
    let Some(text) = raw else {
        return Ok(None);
    };
    Ok(extract_overlay_entry(&text, id))
}

pub(super) fn check_v2_recipe(path: &Path) -> Result<crate::recipe::ValidatedRecipe> {
    let (dir, model_path) = if path.is_dir() {
        (path, path.join("model.json"))
    } else {
        (
            path.parent().unwrap_or_else(|| Path::new(".")),
            path.to_path_buf(),
        )
    };
    let raw = fs::read_to_string(&model_path)
        .with_context(|| format!("failed to read {}", model_path.display()))?;
    let doc: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("invalid JSON in {}", model_path.display()))?;
    let model_ctx = model_path.display().to_string();
    validate_v2_model(&doc, &model_ctx)?;
    let id = doc["model"]["id"]
        .as_str()
        .filter(|s| is_valid_id(s))
        .with_context(|| format!("missing or invalid model.id in {model_ctx}"))?;
    let variants = doc["variants"]
        .as_array()
        .filter(|v| !v.is_empty())
        .with_context(|| format!("missing or empty variants in {model_ctx}"))?;
    let overlays_path = dir.join("overlays.json");
    if overlays_path.is_file() {
        let ov_raw = fs::read_to_string(&overlays_path)
            .with_context(|| format!("failed to read {}", overlays_path.display()))?;
        let ov: serde_json::Value = serde_json::from_str(&ov_raw)
            .with_context(|| format!("invalid JSON in {}", overlays_path.display()))?;
        validate_v2_overlay(&ov, &overlays_path.display().to_string())?;
    }
    let base = &doc["base"];
    let mut combined: Option<crate::recipe::ValidatedRecipe> = None;
    for variant in variants {
        let vname = variant["name"]
            .as_str()
            .filter(|s| is_valid_model_name(s))
            .with_context(|| format!("invalid variant name in {model_ctx}"))?;
        let mut flat = serde_json::Map::new();
        flat.insert("name".into(), serde_json::Value::String(id.to_string()));
        apply_v2_sections(&mut flat, base);
        apply_v2_sections(&mut flat, variant);
        for (label, eff) in expand_required(&doc, vname, flat)? {
            let toml_text = v2_recipe_toml(&serde_json::Value::Object(eff))?;
            let validated = validate_recipe(&toml_text)
                .map_err(|e| anyhow::anyhow!("variant `{label}`: {e}"))?;
            if let Some(acc) = combined.as_mut() {
                for r in validated.repos {
                    if !acc.repos.contains(&r) {
                        acc.repos.push(r);
                    }
                }
                for p in validated.pinned_repos {
                    if !acc.pinned_repos.contains(&p) {
                        acc.pinned_repos.push(p);
                    }
                }
                for m in validated.pinned_magnets {
                    if !acc.pinned_magnets.contains(&m) {
                        acc.pinned_magnets.push(m);
                    }
                }
            } else {
                combined = Some(validated);
            }
        }
    }
    combined.context("expected at least one variant")
}

pub(super) fn copy_env_example(dest: &Path) -> Result<bool> {
    let example = dest.join(".env.example");
    let env = dest.join(".env");
    match fs::symlink_metadata(&example) {
        Ok(meta) if meta.file_type().is_symlink() => {
            bail!("refusing to follow symlink {}", example.display());
        }
        Ok(meta) if !meta.is_file() => return Ok(false),
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", example.display()));
        }
    }
    match fs::symlink_metadata(&env) {
        Ok(meta) if meta.file_type().is_symlink() => {
            bail!("refusing to overwrite symlink {}", env.display());
        }
        Ok(_) => return Ok(false),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", env.display()));
        }
    }
    let mut src = fs::File::open(&example)
        .with_context(|| format!("failed to open {}", example.display()))?;
    let mut dst = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&env)
        .with_context(|| format!("failed to create {}", env.display()))?;
    std::io::copy(&mut src, &mut dst)
        .with_context(|| format!("failed to copy {} to {}", example.display(), env.display()))?;
    Ok(true)
}

async fn fetch_folder_via_http(
    origin: &RepoOrigin,
    resolved_ref: &str,
    id: &str,
    doc: &serde_json::Value,
    dest: &Path,
) -> Result<()> {
    fs::create_dir_all(dest)
        .with_context(|| format!("failed to create directory {}", dest.display()))?;
    let client = build_recipes_http_client(origin)?;
    let model_json =
        match fetch_optional_file(&client, origin, resolved_ref, id, "model.json").await {
            Some(text) => text,
            None => serde_json::to_string_pretty(doc)?,
        };
    fs::write(dest.join("model.json"), model_json.as_bytes())
        .with_context(|| format!("failed to write {}", dest.join("model.json").display()))?;

    for optional_file in ["overlays.json", "README.md", ".env.example"] {
        if let Some(content) =
            fetch_optional_file(&client, origin, resolved_ref, id, optional_file).await
        {
            let _ = fs::write(dest.join(optional_file), content.as_bytes());
        }
    }
    Ok(())
}

async fn fetch_optional_file(
    client: &Client,
    origin: &RepoOrigin,
    resolved_ref: &str,
    id: &str,
    name: &str,
) -> Option<String> {
    let rel = format!("{}/{name}", id.trim_end_matches('/'));
    let url = origin.raw_file_url(resolved_ref, &rel)?;
    if let Ok(content) = fetch_text_url(client, &url).await {
        return Some(content);
    }
    if let RepoOrigin::HttpBase(base) = origin {
        let fallback = format!("{base}/{rel}");
        if let Ok(content) = fetch_text_url(client, &fallback).await {
            return Some(content);
        }
    }
    None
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

fn move_staged_dir(src: &Path, dest: &Path, allow_top_git: bool) -> Result<()> {
    check_no_symlinks(src, allow_top_git)?;
    check_dest_links(dest)?;
    if let Ok(meta) = fs::symlink_metadata(dest) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            bail!("destination {} is not a safe directory", dest.display());
        }
        fs::remove_dir(dest)?;
    }
    fs::rename(src, dest).with_context(|| {
        format!(
            "failed to move fetched recipe {} to {}",
            src.display(),
            dest.display()
        )
    })
}

fn fetch_folder_sparse_git(
    repo_url: &str,
    git_ref: Option<&str>,
    id: &str,
    dest: &Path,
) -> Result<()> {
    if let Some(r) = git_ref
        && r.starts_with('-')
    {
        bail!("invalid git ref `{r}`");
    }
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
                "--",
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
        let pattern = format!("/{}/", id.trim_matches('/'));
        run_git(
            &["sparse-checkout", "set", "--no-cone", &pattern],
            Some(&clone_dir),
        )?;
        run_git(&["checkout", "--quiet", &rev], Some(&clone_dir))?;
        let src = clone_dir.join(id);
        let root_canon = fs::canonicalize(&clone_dir)
            .with_context(|| format!("failed to canonicalize {}", clone_dir.display()))?;
        let meta = fs::symlink_metadata(&src)
            .with_context(|| format!("fetched recipe {} not found", src.display()))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            bail!("fetched recipe {} is not a safe directory", src.display());
        }
        let src_canon = fs::canonicalize(&src)
            .with_context(|| format!("failed to canonicalize {}", src.display()))?;
        if !src_canon.starts_with(&root_canon) {
            bail!("fetched recipe {} escapes clone directory", src.display());
        }
        move_staged_dir(&src, dest, false)
    })();
    let _ = fs::remove_dir_all(&tmp);
    res
}

fn fetch_folder_with_history(
    repo_url: &str,
    git_ref: Option<&str>,
    id: &str,
    dest: &Path,
) -> Result<()> {
    if let Some(r) = git_ref
        && r.starts_with('-')
    {
        bail!("invalid git ref `{r}`");
    }
    let parent = dest.parent().unwrap_or_else(|| Path::new("."));
    let tmp = make_scratch_dir(parent)?;
    let res = (|| -> Result<()> {
        let bare_dir = tmp.join("history.git");
        let bare_str = bare_dir.to_string_lossy().into_owned();
        run_git(
            &["clone", "--quiet", "--bare", "--", repo_url, &bare_str],
            None,
        )?;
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
            &["log", "--format=%H %P%x09%s", "recipe", "--", id],
            Some(&bare_dir),
        )?;
        let expected_suffix = format!(" into {}/", id.trim_end_matches('/'));
        let moved_parent = log_out.lines().find_map(|line| {
            let (hashes, subject) = line.split_once('\t')?;
            if subject.starts_with("Move ") && subject.ends_with(&expected_suffix) {
                hashes.split_whitespace().nth(1).map(str::to_string)
            } else {
                None
            }
        });

        run_git_with_env(
            &["filter-branch", "--subdirectory-filter", id, "--", "recipe"],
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

        let staged = tmp.join("staged");
        let staged_str = staged.to_string_lossy().into_owned();
        run_git(
            &[
                "clone",
                "--quiet",
                "--no-local",
                "--single-branch",
                "--branch",
                "recipe",
                "--",
                &bare_str,
                &staged_str,
            ],
            None,
        )?;
        run_git(
            &["branch", "--quiet", "-m", "recipe", "main"],
            Some(&staged),
        )?;
        run_git(&["remote", "remove", "origin"], Some(&staged))?;

        let prefix = format!("refs/tags/{id}/");
        let refs_out = run_git(
            &["for-each-ref", "--format=%(objectname) %(refname)", &prefix],
            Some(&staged),
        )?;
        for line in refs_out.lines() {
            let mut parts = line.split_whitespace();
            let (Some(sha), Some(full_ref)) = (parts.next(), parts.next()) else {
                continue;
            };
            if let Some(short) = full_ref.strip_prefix(&prefix) {
                let new_ref = format!("refs/tags/{short}");
                run_git(&["update-ref", &new_ref, sha], Some(&staged))?;
                run_git(&["update-ref", "-d", full_ref], Some(&staged))?;
            }
        }

        let exclude_file = staged.join(".git/info/exclude");
        if let Ok(meta) = fs::symlink_metadata(&exclude_file)
            && !meta.file_type().is_symlink()
            && meta.is_file()
        {
            let mut existing = fs::read_to_string(&exclude_file).unwrap_or_default();
            if !existing.ends_with('\n') && !existing.is_empty() {
                existing.push('\n');
            }
            existing.push_str(".env\n");
            let _ = fs::write(&exclude_file, existing);
        }
        move_staged_dir(&staged, dest, true)
    })();
    let _ = fs::remove_dir_all(&tmp);
    res
}

pub(super) fn run_git(args: &[&str], cwd: Option<&Path>) -> Result<String> {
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

/// Measures a flattened v2 recipe's need via `tesserax size`.
async fn measure_v2_need(
    tesserax_bin: &Path,
    paths: &Paths,
    recipe_toml: &str,
    knobs: &InstanceKnobs,
    p2p: P2pEnv,
) -> Option<u64> {
    let staged = StagedDir::create("measure").ok()?;
    fs::write(staged.path().join("recipe.toml"), recipe_toml.as_bytes()).ok()?;
    probe_size(
        tesserax_bin,
        paths,
        staged.path(),
        None,
        knobs,
        None,
        None,
        "",
        None,
        p2p,
    )
    .await
    .ok()
    .map(|s| s.need)
    .filter(|&n| n > 0)
}

/// True when `workload` serves `/v1/chat/completions` in engine surface.
pub fn supports_chat(workload: &str) -> bool {
    let routes = &kindling_core::surface::EngineSurface::current().routes;
    match routes.matches("/v1/chat/completions") {
        Some((chat_workload, _)) => chat_workload == workload,
        None => workload == "llm",
    }
}

/// Engine routes registered for `workload`.
pub fn workload_routes(workload: &str) -> Vec<String> {
    kindling_core::surface::EngineSurface::current()
        .routes
        .routes()
        .iter()
        .filter(|r| r.workload == workload)
        .map(|r| r.route.clone())
        .collect()
}

/// Temporary directory holding a flattened `recipe.toml`, removed on drop.
#[derive(Debug)]
pub struct TempRecipeDir(StagedDir);

impl TempRecipeDir {
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl AsRef<Path> for TempRecipeDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

/// Writes `recipe_toml` into a private temporary directory removed on drop.
pub fn temp_recipe_dir(recipe_toml: &str) -> Result<TempRecipeDir> {
    let staged = StagedDir::create("run")?;
    fs::write(staged.path().join("recipe.toml"), recipe_toml.as_bytes())?;
    Ok(TempRecipeDir(staged))
}

/// Logs the chosen v2 variant and KV dtype to stderr.
pub fn announce_v2(model: &str, pick: &V2Pick, chosen: &V2Chosen) {
    let kv = chosen.kv_dtype.as_deref().unwrap_or("-");
    eprintln!(
        "{model}: class {}, variant {}, KV {kv}",
        pick.class, chosen.variant
    );
}

/// Rejects an explicit `--budget-gb` larger than device memory.
pub fn validate_budget_gb(
    probe: &crate::machine::MachineProbe,
    budget_gb: Option<u64>,
) -> Result<()> {
    if let Some(g) = budget_gb {
        let cap = g.saturating_mul(crate::proto::GIB);
        let total = probe.inventory.device_memory_bytes;
        if total > 0 && cap > total {
            bail!(
                "--budget-gb {g} ({}) exceeds device memory ({})",
                format_bytes(cap),
                format_bytes(total)
            );
        }
    }
    Ok(())
}

/// Resolves v2 `model` for daemon or foreground serve.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_v2_serve(
    tesserax_bin: &Path,
    paths: &Paths,
    model: &str,
    target: V2Target,
    detach: bool,
    (variant, budget_gb): (Option<&str>, Option<u64>),
    knobs: &mut InstanceKnobs,
    p2p: P2pEnv,
) -> Result<(ResolvedRecipe, Option<u64>, Option<bool>)> {
    let model_name = knobs
        .served_model_name
        .clone()
        .unwrap_or_else(|| target.served_name.clone());
    let (room, daemon_cap) = if detach || budget_gb.is_some() {
        let probe = crate::machine::probe_machine(tesserax_bin, paths).await?;
        validate_budget_gb(&probe, budget_gb)?;
        if detach {
            let mut others = crate::local_state::local_config_or_default(paths)?;
            others
                .instances
                .retain(|i| !i.model_name.eq_ignore_ascii_case(&model_name));
            let (limit, cap) = crate::guard::v2_daemon_room(&probe, &others, budget_gb);
            (limit, Some(cap))
        } else {
            (crate::guard::v2_foreground_room(&probe, budget_gb), None)
        }
    } else {
        (None, None)
    };
    if daemon_cap == Some(0) || room == Some(0) {
        bail!(
            "`{model}` does not fit: 0 B of free device memory is available; \
             stop another model or free memory before serving"
        );
    }
    let user_sized = knobs.max_model_len.is_some() || knobs.kv_cache_tokens.is_some();
    let pick = resolve_v2(
        tesserax_bin,
        paths,
        &target.recipe,
        variant,
        knobs.slots,
        room,
        p2p,
    )
    .await?;
    let (resolved, chosen, chosen_need, user_numeric) =
        finalize_v2_pick(model, &target, &pick, knobs)?;
    crate::models_cli::check_p2p_required(&resolved.recipe_toml, p2p.p2p, model)?;
    announce_v2(model, &pick, &chosen);
    let (stored_budget, numeric_override) = match budget_gb {
        Some(g) => {
            let cap = g.saturating_mul(crate::proto::GIB);
            let effective = daemon_cap.map_or(cap, |room_cap| cap.min(room_cap));
            if effective == 0 {
                bail!("`{model}` does not fit: effective memory budget is 0 B");
            }
            (Some(effective), Some(false))
        }
        None if detach => {
            let measured =
                measure_v2_need(tesserax_bin, paths, &resolved.recipe_toml, knobs, p2p).await;
            let base_need = if user_sized {
                measured.unwrap_or(chosen_need)
            } else {
                measured.unwrap_or(0).max(chosen_need)
            };
            if base_need == 0 {
                bail!(
                    "could not determine positive memory requirement for `{model}`; \
                     pass `--budget-gb` or verify `tesserax size`"
                );
            }
            let budget = crate::guard::budget_with_slack(base_need, daemon_cap)?;
            (Some(budget), Some(user_numeric))
        }
        None => ((chosen_need > 0).then_some(chosen_need), Some(user_numeric)),
    };
    Ok((resolved, stored_budget, numeric_override))
}

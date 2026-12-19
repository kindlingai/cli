use super::*;
#[derive(Debug, Clone)]
pub struct FetchResult {
    pub entry: RecipeEntry,
    pub dest_dir: PathBuf,
    pub copied_env: bool,
}

/// Like `@kindlingai/recipe`: `--history`, `--ref`, `--repo`, `.env.example`->`.env`.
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

    // Default destination is `./<id>`.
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

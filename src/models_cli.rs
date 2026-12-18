use crate::guard::{dir_size_bytes, is_valid_weight_repo, split_valid_weight_repo};
use crate::loader::loader_model_name;
use crate::local_state::load_local_config;
use crate::machine::{P2pEnv, apply_tesserax_env};
use crate::paths::{Paths, system_user_name, write_atomic};
use crate::recipe::validate_recipe;
use crate::recipes_cli::resolve_recipe_target;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, IsTerminal, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use tokio::process::Command;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CachedModel {
    pub repo: String,
    pub source: String,
    pub path: PathBuf,
    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RemoveModelReport {
    pub repo: String,
    pub removed_paths: Vec<PathBuf>,
    pub freed_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HfTokenStatus {
    pub configured: bool,
    pub path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode_octal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WeightsDirStatus {
    pub path: PathBuf,
    pub hf_dir: PathBuf,
    pub custom: bool,
    pub source: String,
}

/// Reports the active Tessera weights/recipes cache directory and whether it is customized.
pub fn weights_dir_status(paths: &Paths) -> WeightsDirStatus {
    let (custom, source) = match paths.configured_weights_dir() {
        Some((_, src)) => (true, src.to_string()),
        None => (false, "default".to_string()),
    };
    WeightsDirStatus {
        path: paths.recipes_dir(),
        hf_dir: paths.recipes_hf_dir(),
        custom,
        source,
    }
}

/// Persists an existing Tessera recipes/weights cache directory at `<state>/weights_dir` so
/// Kindling reuses downloaded weights without duplicating them. If `raw_path` points directly
/// at the inner `hf/` directory (and has no nested `hf/`), normalizes to its parent directory
/// and returns `normalized = true`.
pub fn set_weights_dir(paths: &Paths, raw_path: &Path) -> Result<(PathBuf, bool)> {
    if !raw_path.exists() {
        bail!("weights directory does not exist: {}", raw_path.display());
    }
    if !raw_path.is_dir() {
        bail!("weights path is not a directory: {}", raw_path.display());
    }
    let abs = fs::canonicalize(raw_path)
        .with_context(|| format!("failed to resolve weights directory {}", raw_path.display()))?;
    let (resolved, normalized) = if abs.file_name().and_then(|n| n.to_str()) == Some("hf")
        && !abs.join("hf").is_dir()
        && let Some(parent) = abs.parent()
    {
        (parent.to_path_buf(), true)
    } else {
        (abs, false)
    };
    paths.ensure_layout()?;
    let payload = format!("{}\n", resolved.display());
    write_atomic(&paths.weights_dir_file(), payload.as_bytes(), false)
        .context("failed to save weights_dir configuration")?;
    Ok((resolved, normalized))
}

/// Clears `<state>/weights_dir`, returning to the default `<state>/recipes` cache directory.
pub fn clear_weights_dir(paths: &Paths) -> Result<bool> {
    let file = paths.weights_dir_file();
    if !file.exists() {
        return Ok(false);
    }
    fs::remove_file(&file).with_context(|| format!("failed to remove {}", file.display()))?;
    Ok(true)
}

/// Scans `<state>/weights`, `<state>/recipes/hf`, and `<state>/loader/models` and returns
/// cached model entries with their disk sizes.
pub fn list_cached_models(paths: &Paths) -> Vec<CachedModel> {
    let mut entries = Vec::new();

    // 1. <state>/weights (supports both <owner>/<name> and flat <name> directories)
    scan_weights_tree(&paths.weights_dir(), "weights", &mut entries);

    // 2. <state>/recipes/hf/<owner>/<name>
    scan_owner_repo_tree(&paths.recipes_hf_dir(), "recipes/hf", &mut entries);

    // 3. <state>/loader/models/*
    let loader_models_root = paths.loader_dir().join("models");
    if let Ok(dir_entries) = fs::read_dir(&loader_models_root) {
        let catalog_map = crate::loader::read_catalog_name_to_repo(&paths.loader_dir());
        for entry in dir_entries.flatten() {
            let model_path = entry.path();
            if !model_path.is_dir() {
                continue;
            }
            let Some(dir_name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if dir_name.is_empty() || dir_name == "." || dir_name == ".." {
                continue;
            }
            let repo = if let Some(mapped) = catalog_map.get(&dir_name) {
                mapped.clone()
            } else {
                let candidate = dir_name.replacen("--", "/", 1);
                if is_valid_weight_repo(&candidate) {
                    candidate
                } else {
                    dir_name
                }
            };
            entries.push(CachedModel {
                repo,
                source: "loader".to_string(),
                bytes: dir_size_bytes(&model_path),
                path: model_path,
            });
        }
    }

    entries.sort_by(|a, b| a.repo.cmp(&b.repo).then_with(|| a.source.cmp(&b.source)));
    entries
}

fn scan_owner_repo_tree(root: &Path, source: &str, out: &mut Vec<CachedModel>) {
    let Ok(owners) = fs::read_dir(root) else {
        return;
    };
    for owner_entry in owners.flatten() {
        let owner_path = owner_entry.path();
        if !owner_path.is_dir() {
            continue;
        }
        let Some(owner) = owner_entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Ok(repos) = fs::read_dir(&owner_path) else {
            continue;
        };
        for repo_entry in repos.flatten() {
            let repo_path = repo_entry.path();
            if !repo_path.is_dir() {
                continue;
            }
            let Some(repo) = repo_entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            let key = format!("{owner}/{repo}");
            if is_valid_weight_repo(&key) {
                out.push(CachedModel {
                    repo: key,
                    source: source.to_string(),
                    bytes: dir_size_bytes(&repo_path),
                    path: repo_path,
                });
            }
        }
    }
}

fn scan_weights_tree(root: &Path, source: &str, out: &mut Vec<CachedModel>) {
    let Ok(top_entries) = fs::read_dir(root) else {
        return;
    };
    for top in top_entries.flatten() {
        let top_path = top.path();
        if !top_path.is_dir() {
            continue;
        }
        let Some(top_name) = top.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if top_name.starts_with('.') {
            continue;
        }
        // Check whether this directory contains nested repo subdirectories (owner/repo)
        // vs direct weight files (single-level model folder).
        let mut child_dirs = Vec::new();
        let mut has_files = false;
        if let Ok(children) = fs::read_dir(&top_path) {
            for child in children.flatten() {
                let cp = child.path();
                if cp.is_dir() {
                    if let Some(name) = child.file_name().to_str()
                        && !name.starts_with('.')
                    {
                        child_dirs.push((name.to_string(), cp));
                    }
                } else if cp.is_file() {
                    has_files = true;
                }
            }
        }

        if !has_files && !child_dirs.is_empty() {
            for (repo_name, repo_path) in child_dirs {
                let key = format!("{top_name}/{repo_name}");
                if is_valid_weight_repo(&key) {
                    out.push(CachedModel {
                        repo: key,
                        source: source.to_string(),
                        bytes: dir_size_bytes(&repo_path),
                        path: repo_path,
                    });
                }
            }
        } else {
            out.push(CachedModel {
                repo: top_name,
                source: source.to_string(),
                bytes: dir_size_bytes(&top_path),
                path: top_path,
            });
        }
    }
}

/// Validates a model repo target for deletion (either `owner/name` or a safe single segment).
fn parse_removable_repo(repo: &str) -> Result<(Option<&str>, &str)> {
    let trimmed = repo.trim().trim_end_matches('/');
    if trimmed.is_empty() || trimmed.contains("..") || trimmed.starts_with('/') {
        bail!("invalid model repository name `{repo}`");
    }
    if let Some((owner, name)) = split_valid_weight_repo(trimmed) {
        return Ok((Some(owner), name));
    }
    if !trimmed.contains('/')
        && !trimmed.contains('\\')
        && !trimmed.starts_with('.')
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Ok((None, trimmed));
    }
    bail!("invalid model repository name `{repo}` (expected `owner/name` or cached model name)");
}

fn in_use_local_repos(paths: &Paths) -> BTreeSet<String> {
    let mut used = BTreeSet::new();
    if let Ok(Some(cfg)) = load_local_config(paths) {
        for inst in &cfg.instances {
            if let Ok(validated) = validate_recipe(&inst.recipe_toml) {
                for r in validated.repos {
                    used.insert(r);
                }
            }
        }
    }
    used
}

/// Removes cached weights for `repo` across `<state>/weights`, `<state>/recipes/hf`,
/// `<state>/recipes/hf-headers`, and `<state>/loader/models`.
pub fn remove_cached_model(paths: &Paths, repo: &str, force: bool) -> Result<RemoveModelReport> {
    let (owner_opt, name) = parse_removable_repo(repo)?;
    let normalized = match owner_opt {
        Some(owner) => format!("{owner}/{name}"),
        None => name.to_string(),
    };

    if !force && in_use_local_repos(paths).contains(&normalized) {
        bail!(
            "model `{normalized}` is referenced by an active local instance in local.toml; stop it first (`kindling stop`) or pass --force"
        );
    }

    let mut removed_paths = Vec::new();
    let mut freed_bytes = 0u64;

    let mut try_remove_dir = |target: PathBuf, parent_to_prune: Option<PathBuf>| -> Result<()> {
        if target.is_dir() {
            let size = dir_size_bytes(&target);
            fs::remove_dir_all(&target)
                .with_context(|| format!("failed to remove {}", target.display()))?;
            freed_bytes = freed_bytes.saturating_add(size);
            removed_paths.push(target);
            if let Some(parent) = parent_to_prune {
                cleanup_empty_dir(&parent);
            }
        }
        Ok(())
    };

    match owner_opt {
        Some(owner) => {
            try_remove_dir(
                paths.weights_dir().join(owner).join(name),
                Some(paths.weights_dir().join(owner)),
            )?;
            try_remove_dir(
                paths.recipes_hf_dir().join(owner).join(name),
                Some(paths.recipes_hf_dir().join(owner)),
            )?;
            try_remove_dir(
                paths.recipes_hf_headers_dir().join(owner).join(name),
                Some(paths.recipes_hf_headers_dir().join(owner)),
            )?;

            let loader_name = loader_model_name(&normalized);
            let _ = crate::loader::delete_loader_request_sync(&paths.loader_dir(), &loader_name);
            try_remove_dir(paths.loader_dir().join("models").join(&loader_name), None)?;
        }
        None => {
            try_remove_dir(paths.weights_dir().join(name), None)?;
            let _ = crate::loader::delete_loader_request_sync(&paths.loader_dir(), name);
            try_remove_dir(paths.loader_dir().join("models").join(name), None)?;
        }
    }

    if removed_paths.is_empty() {
        bail!("no cached weights found for `{normalized}`");
    }

    Ok(RemoveModelReport {
        repo: normalized,
        removed_paths,
        freed_bytes,
    })
}

fn cleanup_empty_dir(dir: &Path) {
    if let Ok(mut it) = fs::read_dir(dir)
        && it.next().is_none()
    {
        let _ = fs::remove_dir(dir);
    }
}

/// Returns a clear, friendly error when peer-to-peer downloads are disabled and the recipe
/// relies on peer-to-peer-only weights (no Hugging Face fallback).
pub fn check_p2p_required(recipe_toml: &str, p2p_enabled: bool, target: &str) -> Result<()> {
    if p2p_enabled {
        return Ok(());
    }
    if let Ok(validated) = validate_recipe(recipe_toml)
        && validated.has_p2p_only_weights()
    {
        bail!(
            "`{target}` is only available via peer-to-peer downloads, but peer-to-peer is disabled. \
             Remove `--no-p2p` (or set `p2p = true` in settings) to download it."
        );
    }
    Ok(())
}

/// Detects whether `tesserax` output reported that peer-to-peer downloads are disabled.
pub fn is_p2p_disabled_output(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    [
        "peer-to-peer is disabled",
        "peer-to-peer downloads are disabled",
        "peer-to-peer download is disabled",
        "p2p is disabled",
        "p2p disabled",
        "p2p_disabled",
        "tessera_no_p2p",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

async fn run_tesserax_fetch_checked(
    cmd: &mut Command,
    tesserax_bin: &Path,
    target: &str,
    p2p_enabled: bool,
) -> Result<()> {
    use tokio::io::AsyncReadExt;

    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::piped());

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to run {} fetch", tesserax_bin.display()))?;
    let mut stderr = child.stderr.take();
    let mut captured = String::new();

    if let Some(ref mut err_pipe) = stderr {
        let mut buf = [0u8; 4096];
        let mut out = io::stderr();
        loop {
            let n = err_pipe.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            let _ = out.write_all(&buf[..n]);
            let _ = out.flush();
            if captured.len() < 16 * 1024 {
                captured.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        }
    }

    let status = child
        .wait()
        .await
        .with_context(|| format!("failed to wait on {} fetch", tesserax_bin.display()))?;
    if !status.success() {
        if !p2p_enabled && is_p2p_disabled_output(&captured) {
            bail!(
                "`{target}` requires peer-to-peer downloads, which are currently disabled. \
                 Remove `--no-p2p` (or set `p2p = true` in settings) to download it."
            );
        }
        bail!("tesserax fetch exited with status {status}");
    }
    Ok(())
}

/// Pulls weights using `tesserax fetch`.
/// Accepts a recipe ID, local recipe `.toml` / directory, pinned HF spec (`owner/name@<sha>`),
/// or raw HF repo spec (`owner/name[@rev]`).
pub async fn pull_model(
    paths: &Paths,
    tesserax_bin: &Path,
    target: &str,
    repo: Option<&str>,
    git_ref: Option<&str>,
    p2p: P2pEnv,
) -> Result<()> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        bail!("model or recipe target must not be empty");
    }

    let as_path = Path::new(trimmed);
    let is_local_recipe =
        as_path.is_file() || (as_path.is_dir() && as_path.join("recipe.toml").is_file());
    let looks_like_raw_hf = trimmed.contains('/')
        && !is_local_recipe
        && crate::recipe::parse_pinned_hf_parts(trimmed).is_none();

    if looks_like_raw_hf {
        let mut cmd = Command::new(tesserax_bin);
        cmd.arg("fetch").arg(trimmed);
        apply_tesserax_env(&mut cmd, paths, None, None, p2p);
        return run_tesserax_fetch_checked(&mut cmd, tesserax_bin, trimmed, p2p.p2p).await;
    }

    let resolved = resolve_recipe_target(paths, trimmed, None, repo, git_ref).await?;
    check_p2p_required(&resolved.recipe_toml, p2p.p2p, trimmed)?;

    let tmp_dir = std::env::temp_dir().join(format!(
        "kindling-pull-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    fs::create_dir_all(&tmp_dir)?;
    fs::write(tmp_dir.join("recipe.toml"), resolved.recipe_toml.as_bytes())?;

    let mut cmd = Command::new(tesserax_bin);
    cmd.arg("--recipe").arg(&tmp_dir).arg("fetch");
    apply_tesserax_env(&mut cmd, paths, None, None, p2p);

    let res = run_tesserax_fetch_checked(&mut cmd, tesserax_bin, trimmed, p2p.p2p).await;
    let _ = fs::remove_dir_all(&tmp_dir);
    res
}

/// Writes a Hugging Face token to `<state>/hf_token` with mode `0600`.
pub fn set_hf_token(paths: &Paths, token: &str) -> Result<PathBuf> {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        bail!("Hugging Face token must not be empty");
    }
    let token_path = paths.hf_token_file();
    if let Err(err) = write_atomic(&token_path, format!("{trimmed}\n").as_bytes(), true) {
        if is_permission_denied(&err) {
            bail!(
                "permission denied writing {}. For a system install, run: sudo -u {} kindling models hf-token set",
                token_path.display(),
                system_user_name()
            );
        }
        return Err(err);
    }
    Ok(token_path)
}

/// Reads a Hugging Face token from stdin. When stdin is a TTY, prompts on stderr
/// and masks each typed or pasted character with `*`. When piped, reads one line
/// silently so scripting (`printf '%s\n' "$HF_TOKEN" | kindling models hf-token set`)
/// works without noise.
pub fn read_hf_token_from_stdin(replacing: bool) -> Result<String> {
    if io::stdin().is_terminal() {
        let prompt = if replacing {
            "Enter Hugging Face token (replaces existing): "
        } else {
            "Enter Hugging Face token: "
        };
        read_hf_token_tty(prompt)
    } else {
        let stdin = io::stdin();
        let mut line = String::new();
        stdin
            .lock()
            .read_line(&mut line)
            .context("failed to read Hugging Face token from stdin")?;
        Ok(line)
    }
}

/// Reads a Hugging Face token from stdin and writes it to `<state>/hf_token` with mode `0600`.
pub fn set_hf_token_from_stdin(paths: &Paths) -> Result<PathBuf> {
    let raw = read_hf_token_from_stdin(false)?;
    set_hf_token(paths, &raw)
}

/// Checks whether direct writes into `paths.root()` are permitted before prompting
/// interactively, so users are never asked to paste a token only to hit permission denied.
pub fn check_hf_token_writable(paths: &Paths, socket_permission_denied: bool) -> Result<()> {
    let root = paths.root();
    if !root.exists() {
        return Ok(());
    }
    let probe = root.join(format!(
        ".hf_token.probe.{}.{:016x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    match OpenOptions::new().create_new(true).write(true).open(&probe) {
        Ok(_) => {
            let _ = fs::remove_file(&probe);
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            let token_path = paths.hf_token_file();
            if socket_permission_denied {
                bail!(
                    "permission denied writing {} (and the running daemon's control socket denied access). Restart the Kindling daemon after updating, or run: sudo -u {} kindling models hf-token set",
                    token_path.display(),
                    system_user_name()
                );
            }
            bail!(
                "permission denied writing {}. Start the Kindling daemon, or for a system install run: sudo -u {} kindling models hf-token set",
                token_path.display(),
                system_user_name()
            );
        }
        Err(_) => Ok(()),
    }
}

#[cfg(unix)]
fn read_hf_token_tty(prompt: &str) -> Result<String> {
    use nix::sys::termios::{LocalFlags, SetArg, SpecialCharacterIndices, tcgetattr, tcsetattr};
    use std::os::fd::AsFd;

    let stdin = io::stdin();
    let orig = tcgetattr(stdin.as_fd()).context("failed to read terminal attributes")?;
    let mut raw = orig.clone();
    raw.local_flags
        .remove(LocalFlags::ECHO | LocalFlags::ICANON | LocalFlags::ISIG);
    raw.control_chars[SpecialCharacterIndices::VMIN as usize] = 1;
    raw.control_chars[SpecialCharacterIndices::VTIME as usize] = 0;

    struct TermiosGuard<'a> {
        fd: std::os::fd::BorrowedFd<'a>,
        orig: nix::sys::termios::Termios,
    }
    impl Drop for TermiosGuard<'_> {
        fn drop(&mut self) {
            let _ = tcsetattr(self.fd, SetArg::TCSANOW, &self.orig);
        }
    }

    tcsetattr(stdin.as_fd(), SetArg::TCSANOW, &raw)
        .context("failed to configure terminal for masked input")?;
    let guard = TermiosGuard {
        fd: stdin.as_fd(),
        orig,
    };

    let stderr = io::stderr();
    let result = read_masked_token(stdin.lock(), stderr.lock(), prompt);
    drop(guard);
    result
}

#[cfg(windows)]
fn read_hf_token_tty(prompt: &str) -> Result<String> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::System::Console::{
        ENABLE_ECHO_INPUT, ENABLE_LINE_INPUT, ENABLE_PROCESSED_INPUT, GetConsoleMode,
        SetConsoleMode,
    };

    let stdin = io::stdin();
    let handle = stdin.as_raw_handle();
    let mut orig_mode: u32 = 0;
    // SAFETY: `handle` is the live stdin console handle and `orig_mode` is writable.
    if unsafe { GetConsoleMode(handle, &mut orig_mode) } == 0 {
        return Err(io::Error::last_os_error()).context("failed to read console mode");
    }
    let raw_mode = orig_mode & !(ENABLE_ECHO_INPUT | ENABLE_LINE_INPUT | ENABLE_PROCESSED_INPUT);
    // SAFETY: `handle` is the live stdin console handle.
    if unsafe { SetConsoleMode(handle, raw_mode) } == 0 {
        return Err(io::Error::last_os_error())
            .context("failed to configure console for masked input");
    }

    struct ConsoleModeGuard {
        handle: *mut std::ffi::c_void,
        orig_mode: u32,
    }
    impl Drop for ConsoleModeGuard {
        fn drop(&mut self) {
            // SAFETY: restores the saved mode on the same stdin console handle.
            unsafe {
                let _ = SetConsoleMode(self.handle, self.orig_mode);
            }
        }
    }
    let guard = ConsoleModeGuard { handle, orig_mode };

    let stderr = io::stderr();
    let result = read_masked_token(stdin.lock(), stderr.lock(), prompt);
    drop(guard);
    result
}

#[cfg(not(any(unix, windows)))]
fn read_hf_token_tty(prompt: &str) -> Result<String> {
    let mut stderr = io::stderr();
    stderr.write_all(prompt.as_bytes())?;
    stderr.flush()?;
    let stdin = io::stdin();
    let mut line = String::new();
    stdin
        .lock()
        .read_line(&mut line)
        .context("failed to read Hugging Face token from stdin")?;
    Ok(line)
}

fn read_byte<R: Read>(reader: &mut R) -> io::Result<Option<u8>> {
    let mut b = [0u8; 1];
    loop {
        match reader.read(&mut b) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(b[0])),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

/// Pure masked-line reader used in raw terminal mode: displays `prompt`, echoes `*` for
/// each character typed or pasted, supports Backspace/Ctrl-U/Ctrl-C/Ctrl-D, and ignores
/// ANSI escape sequences (including bracketed paste markers `\x1b[200~` / `\x1b[201~`).
fn read_masked_token<R: Read, W: Write>(
    mut reader: R,
    mut writer: W,
    prompt: &str,
) -> Result<String> {
    writer.write_all(prompt.as_bytes())?;
    writer.flush()?;

    let mut token = String::new();
    let mut utf8_buf = Vec::with_capacity(4);
    let mut utf8_expected = 0usize;

    loop {
        let Some(b) = read_byte(&mut reader).context("failed to read Hugging Face token")? else {
            writer.write_all(b"\n")?;
            writer.flush()?;
            break;
        };

        if utf8_expected > 0 {
            if (b & 0b1100_0000) == 0b1000_0000 {
                utf8_buf.push(b);
                if utf8_buf.len() == utf8_expected {
                    if let Ok(s) = std::str::from_utf8(&utf8_buf) {
                        for ch in s.chars() {
                            token.push(ch);
                            writer.write_all(b"*")?;
                        }
                        writer.flush()?;
                    }
                    utf8_buf.clear();
                    utf8_expected = 0;
                }
                continue;
            }
            utf8_buf.clear();
            utf8_expected = 0;
        }

        match b {
            b'\r' | b'\n' => {
                writer.write_all(b"\n")?;
                writer.flush()?;
                break;
            }
            0x03 => {
                writer.write_all(b"\n")?;
                writer.flush()?;
                bail!("cancelled");
            }
            0x04 => {
                writer.write_all(b"\n")?;
                writer.flush()?;
                if token.is_empty() {
                    bail!("cancelled");
                }
                break;
            }
            0x7f | 0x08 => {
                if token.pop().is_some() {
                    writer.write_all(b"\x08 \x08")?;
                    writer.flush()?;
                }
            }
            0x15 => {
                let count = token.chars().count();
                token.clear();
                for _ in 0..count {
                    writer.write_all(b"\x08 \x08")?;
                }
                writer.flush()?;
            }
            0x1b => {
                // Consume ANSI escape sequences (e.g. bracketed paste `\x1b[200~`, arrows).
                if let Some(next) = read_byte(&mut reader)? {
                    if next == b'[' {
                        while let Some(c) = read_byte(&mut reader)? {
                            if (0x40..=0x7e).contains(&c) {
                                break;
                            }
                        }
                    } else if next == b'O' {
                        let _ = read_byte(&mut reader)?;
                    }
                }
            }
            0x20..=0x7e => {
                token.push(b as char);
                writer.write_all(b"*")?;
                writer.flush()?;
            }
            0xc2..=0xdf => {
                utf8_buf.clear();
                utf8_buf.push(b);
                utf8_expected = 2;
            }
            0xe0..=0xef => {
                utf8_buf.clear();
                utf8_buf.push(b);
                utf8_expected = 3;
            }
            0xf0..=0xf4 => {
                utf8_buf.clear();
                utf8_buf.push(b);
                utf8_expected = 4;
            }
            _ => {}
        }
    }

    Ok(token)
}

/// Inspects `<state>/hf_token` without revealing the full token value.
pub fn hf_token_status(paths: &Paths) -> HfTokenStatus {
    let token_path = paths.hf_token_file();
    let meta = fs::metadata(&token_path).ok();
    #[cfg(unix)]
    let mode_octal = meta
        .as_ref()
        .map(|m| format!("{:04o}", m.permissions().mode() & 0o777));
    #[cfg(not(unix))]
    let mode_octal = None;

    match fs::read_to_string(&token_path) {
        Ok(raw) => {
            let trimmed = raw.trim();
            let token = (!trimmed.is_empty()).then(|| trimmed.to_string());
            let preview = token.as_deref().map(mask_token);
            HfTokenStatus {
                configured: token.is_some(),
                path: token_path,
                mode_octal,
                preview,
            }
        }
        Err(err)
            if err.kind() == io::ErrorKind::PermissionDenied
                && meta.as_ref().is_some_and(|m| m.is_file() && m.len() > 0) =>
        {
            // Owned by the service user at 0600 and unreadable directly when the daemon is stopped.
            HfTokenStatus {
                configured: true,
                path: token_path,
                mode_octal,
                preview: None,
            }
        }
        Err(_) => HfTokenStatus {
            configured: false,
            path: token_path,
            mode_octal,
            preview: None,
        },
    }
}

fn mask_token(tok: &str) -> String {
    let chars: Vec<char> = tok.chars().collect();
    if chars.len() <= 6 {
        return "*".repeat(chars.len());
    }
    let prefix: String = chars[..4].iter().collect();
    format!("{prefix}... ({} chars)", chars.len())
}

/// Removes `<state>/hf_token` if present. Returns `true` if a file was removed.
pub fn clear_hf_token(paths: &Paths) -> Result<bool> {
    let token_path = paths.hf_token_file();
    match fs::remove_file(&token_path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            bail!(
                "permission denied removing {}. For a system install, run: sudo -u {} kindling models hf-token clear",
                token_path.display(),
                system_user_name()
            );
        }
        Err(err) => Err(err).with_context(|| format!("failed to remove {}", token_path.display())),
    }
}

fn is_permission_denied(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<io::Error>()
            .is_some_and(|io_err| io_err.kind() == io::ErrorKind::PermissionDenied)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::InstallMode;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_paths(label: &str) -> (PathBuf, Paths) {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "kindling-models-cli-test-{label}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let paths = Paths::with_root(dir.clone(), InstallMode::User);
        paths.ensure_layout().unwrap();
        (dir, paths)
    }

    #[test]
    fn list_and_remove_cached_models_across_weights_hf_and_loader() {
        let (dir, paths) = temp_paths("ls-rm");

        // 1. <state>/weights/kindlingai/alpha
        let w_dir = paths.weights_dir().join("kindlingai").join("alpha");
        fs::create_dir_all(&w_dir).unwrap();
        fs::write(w_dir.join("model.bin"), vec![1u8; 4096]).unwrap();

        // 2. <state>/recipes/hf/kindlingai/beta
        let hf_dir = paths.recipes_hf_dir().join("kindlingai").join("beta");
        fs::create_dir_all(&hf_dir).unwrap();
        fs::write(hf_dir.join("weights.safetensors"), vec![2u8; 8192]).unwrap();

        // 3. <state>/loader/models/kindlingai--gamma
        let loader_dir = paths.loader_dir().join("models").join("kindlingai--gamma");
        fs::create_dir_all(&loader_dir).unwrap();
        fs::write(loader_dir.join("shard.bin"), vec![3u8; 2048]).unwrap();

        let models = list_cached_models(&paths);
        assert_eq!(models.len(), 3);
        assert_eq!(models[0].repo, "kindlingai/alpha");
        assert_eq!(models[0].source, "weights");
        assert_eq!(models[0].bytes, 4096);

        assert_eq!(models[1].repo, "kindlingai/beta");
        assert_eq!(models[1].source, "recipes/hf");
        assert_eq!(models[1].bytes, 8192);

        assert_eq!(models[2].repo, "kindlingai/gamma");
        assert_eq!(models[2].source, "loader");
        assert_eq!(models[2].bytes, 2048);

        // Remove kindlingai/alpha
        let rep = remove_cached_model(&paths, "kindlingai/alpha", false).unwrap();
        assert_eq!(rep.freed_bytes, 4096);
        assert!(!w_dir.exists());

        // Remove kindlingai/gamma
        let rep_g = remove_cached_model(&paths, "kindlingai/gamma", false).unwrap();
        assert_eq!(rep_g.freed_bytes, 2048);
        assert!(!loader_dir.exists());

        // Reject traversal
        assert!(remove_cached_model(&paths, "../etc/passwd", false).is_err());

        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn hf_token_set_status_clear_enforces_0600() {
        let (dir, paths) = temp_paths("hf-token");

        let st0 = hf_token_status(&paths);
        assert!(!st0.configured);

        let token_path = set_hf_token(&paths, "hf_secret_1234567890").unwrap();
        assert_eq!(token_path, paths.hf_token_file());
        let mode = fs::metadata(&token_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let st1 = hf_token_status(&paths);
        assert!(st1.configured);
        assert_eq!(st1.mode_octal.as_deref(), Some("0600"));
        assert!(!st1.preview.as_deref().unwrap_or("").contains("1234567890"));

        assert!(clear_hf_token(&paths).unwrap());
        assert!(!clear_hf_token(&paths).unwrap());
        assert!(!hf_token_status(&paths).configured);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn masked_token_reader_prompts_masks_and_handles_edits_and_bracketed_paste() {
        // Basic paste with bracketed paste sequences and Enter.
        let mut out = Vec::new();
        let input = b"\x1b[200~hf_abc123\x1b[201~\r";
        let tok = read_masked_token(&input[..], &mut out, "Enter Hugging Face token: ").unwrap();
        assert_eq!(tok, "hf_abc123");
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "Enter Hugging Face token: *********\n"
        );

        // Backspace and Ctrl-U edit handling.
        let mut out = Vec::new();
        let input = b"wrong\x15hf_abX\x7fc\n";
        let tok = read_masked_token(&input[..], &mut out, "Prompt: ").unwrap();
        assert_eq!(tok, "hf_abc");
        let rendered = String::from_utf8(out).unwrap();
        assert!(rendered.starts_with("Prompt: "));
        assert!(!rendered.contains("hf_abc"));
        assert!(!rendered.contains("wrong"));

        // Ctrl-C cancels cleanly.
        let mut out = Vec::new();
        let err = read_masked_token(&b"hf_partial\x03"[..], &mut out, "Prompt: ").unwrap_err();
        assert!(err.to_string().contains("cancelled"));
    }

    #[cfg(unix)]
    #[test]
    fn hf_token_status_reports_configured_when_file_is_unreadable_non_empty() {
        let (dir, paths) = temp_paths("hf-token-unreadable");
        let token_path = set_hf_token(&paths, "hf_secret_unreadable_12345").unwrap();
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o000)).unwrap();

        let can_still_read = fs::read_to_string(&token_path).is_ok();
        let st = hf_token_status(&paths);
        assert!(st.configured);
        if !can_still_read {
            assert_eq!(st.preview, None);
            assert_eq!(st.mode_octal.as_deref(), Some("0000"));
        }

        let _ = fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn weights_dir_set_normalizes_hf_subdir_and_reuses_existing_models() {
        let (dir, paths) = temp_paths("weights-dir");
        let external = dir.join("existing-tessera");
        let hf_repo = external.join("hf").join("kindlingai").join("qwen4-test");
        fs::create_dir_all(&hf_repo).unwrap();
        fs::write(hf_repo.join("model.safetensors"), vec![7u8; 1024]).unwrap();

        let st0 = weights_dir_status(&paths);
        assert!(!st0.custom);
        assert_eq!(st0.source, "default");

        // Pointing at `<external>/hf` normalizes cleanly to `<external>`.
        let (resolved, normalized) = set_weights_dir(&paths, &external.join("hf")).unwrap();
        assert!(normalized);
        assert_eq!(resolved, fs::canonicalize(&external).unwrap());

        let st1 = weights_dir_status(&paths);
        assert!(st1.custom);
        assert_eq!(st1.source, "config");
        assert_eq!(st1.path, resolved);
        assert_eq!(paths.recipes_hf_dir(), resolved.join("hf"));

        let models = list_cached_models(&paths);
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].repo, "kindlingai/qwen4-test");
        assert_eq!(models[0].bytes, 1024);

        assert!(clear_weights_dir(&paths).unwrap());
        assert!(!clear_weights_dir(&paths).unwrap());
        assert!(!weights_dir_status(&paths).custom);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn check_p2p_required_handles_p2p_only_and_dual_recipes() {
        let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let rev = "1111111111111111111111111111111111111111";
        let p2p_only = format!(
            "name = \"p2p-only\"\n[weights]\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\nrevision = \"abc1234\"\n"
        );
        let dual = format!(
            "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual@{rev}\"\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\n"
        );

        assert!(check_p2p_required(&p2p_only, true, "p2p-only").is_ok());
        let err = check_p2p_required(&p2p_only, false, "p2p-only")
            .unwrap_err()
            .to_string();
        assert!(err.contains("peer-to-peer"), "{err}");
        assert!(err.contains("--no-p2p"), "{err}");

        // Dual-source recipe falls back to Hub when peer-to-peer is disabled.
        assert!(check_p2p_required(&dual, false, "dual").is_ok());
    }

    #[tokio::test]
    async fn pull_model_errors_gracefully_for_p2p_only_with_no_p2p() {
        let (dir, paths) = temp_paths("pull-no-p2p");
        let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let recipe_path = dir.join("p2p-only.toml");
        fs::write(
            &recipe_path,
            format!(
                "name = \"p2p-only\"\n[weights]\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\nrevision = \"abc1234\"\n"
            ),
        )
        .unwrap();

        let err = pull_model(
            &paths,
            Path::new("/nonexistent/tesserax"),
            recipe_path.to_str().unwrap(),
            None,
            None,
            P2pEnv {
                p2p: false,
                p2p_seed: false,
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("peer-to-peer"), "{err}");
        assert!(err.contains("--no-p2p"), "{err}");

        #[cfg(unix)]
        {
            // Also verify tesserax returning a P2P-disabled stderr message surfaces cleanly.
            let fake_bin = dir.join("fake-tesserax");
            fs::write(
                &fake_bin,
                "#!/bin/sh\necho 'error: peer-to-peer is disabled via TESSERA_NO_P2P' >&2\nexit 1\n",
            )
            .unwrap();
            fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
            let err = pull_model(
                &paths,
                &fake_bin,
                "kindlingai/raw-model",
                None,
                None,
                P2pEnv {
                    p2p: false,
                    p2p_seed: false,
                },
            )
            .await
            .unwrap_err()
            .to_string();
            assert!(err.contains("requires peer-to-peer downloads"), "{err}");
        }

        let _ = fs::remove_dir_all(&dir);
    }
}

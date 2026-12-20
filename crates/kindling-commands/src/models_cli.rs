use crate::guard::{
    MIN_TESSERAX_LIVE_VERSION, dir_size_bytes, is_valid_weight_repo, split_valid_weight_repo,
    tesserax_supports_live,
};
use crate::loader::loader_model_name;
use crate::local_state::{load_local_config, recipe_workload};
use crate::machine::{P2pEnv, apply_tesserax_env};
use crate::paths::{Paths, system_user_name, write_atomic};
use crate::proto::InstanceKnobs;
use crate::recipe::{LIVE_WORKLOAD, validate_recipe};
use crate::recipes_cli::{
    is_v2_target, resolve_recipe_target, resolve_v2_recipe, runtime_tesserax_version,
};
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

/// The active Tessera cache directory and whether it's custom.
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

/// Saves `<state>/weights_dir`. Inner `hf/` becomes parent (`true`).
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

/// Cached models and sizes from weights, recipes/hf and loader.
pub fn list_cached_models(paths: &Paths) -> Vec<CachedModel> {
    let mut entries = Vec::new();

    // 1. <state>/weights (supports both <owner>/<name> and flat <name> directories)
    scan_weights_tree(&paths.weights_dir(), "weights", &mut entries);

    // 2. <state>/recipes/hf/<owner>/<name>
    scan_owner_repo_tree(&paths.recipes_hf_dir(), "recipes/hf", &mut entries);

    // 3. <state>/loader/models/*
    let loader_models_root = paths.loader_dir().join("models");
    if let Ok(dir_entries) = fs::read_dir(&loader_models_root) {
        let catalog_map = crate::loader::read_catalog_repos(&paths.loader_dir());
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
        // Nested `owner/repo` dirs, or a single-level model folder?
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

/// Accepts `owner/name` or one safe segment for deletion.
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

fn in_use_repos(paths: &Paths) -> BTreeSet<String> {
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

/// Removes `repo` from weights, recipes/hf, hf-headers and loader.
pub fn remove_cached_model(paths: &Paths, repo: &str, force: bool) -> Result<RemoveModelReport> {
    let (owner_opt, name) = parse_removable_repo(repo)?;
    let normalized = match owner_opt {
        Some(owner) => format!("{owner}/{name}"),
        None => name.to_string(),
    };

    if !force && in_use_repos(paths).contains(&normalized) {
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

/// Friendly error when P2P is off but weights require it.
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
fn is_p2p_disabled_output(text: &str) -> bool {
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

/// `tesserax fetch` for a recipe ID/path or HF `repo[@rev]`.
pub async fn pull_model(
    paths: &Paths,
    tesserax_bin: &Path,
    target: &str,
    (variant, repo, git_ref): (Option<&str>, Option<&str>, Option<&str>),
    p2p: P2pEnv,
) -> Result<()> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        bail!("model or recipe target must not be empty");
    }
    let variant = variant.filter(|v| !v.trim().is_empty());
    crate::machine::use_engine(tesserax_bin, paths).await;

    let as_path = Path::new(trimmed);
    let is_local_recipe = as_path.is_file()
        || (as_path.is_dir()
            && (as_path.join("recipe.toml").is_file() || as_path.join("model.json").is_file()));
    let hf_repo_part = trimmed.split('@').next().unwrap_or(trimmed);
    let looks_like_raw_hf = !is_local_recipe
        && is_valid_weight_repo(hf_repo_part)
        && crate::recipe::parse_pinned_hf_parts(trimmed).is_none();

    if looks_like_raw_hf {
        if variant.is_some() {
            bail!("--variant applies to v2 recipes only, and `{trimmed}` is not one");
        }
        let mut cmd = Command::new(tesserax_bin);
        cmd.arg("fetch").arg(trimmed);
        apply_tesserax_env(&mut cmd, paths, None, None, p2p);
        return run_tesserax_fetch_checked(&mut cmd, tesserax_bin, trimmed, p2p.p2p).await;
    }

    let resolved = if is_v2_target(trimmed) {
        let mut knobs = InstanceKnobs::default();
        resolve_v2_recipe(
            paths,
            tesserax_bin,
            trimmed,
            (variant, repo, git_ref),
            &mut knobs,
            p2p,
        )
        .await?
        .0
    } else {
        if variant.is_some() {
            bail!("--variant applies to v2 recipes only, and `{trimmed}` is not one");
        }
        resolve_recipe_target(trimmed, None)?
    };
    check_p2p_required(&resolved.recipe_toml, p2p.p2p, trimmed)?;
    if recipe_workload(&resolved.recipe_toml, None)? == LIVE_WORKLOAD {
        let ver = runtime_tesserax_version(paths, tesserax_bin).await;
        if !tesserax_supports_live(&ver) {
            bail!(
                "live recipes need tesserax {MIN_TESSERAX_LIVE_VERSION} or newer but {ver} is installed; \
                 install a newer engine with `kindling system components install tesserax`"
            );
        }
    }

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

/// Reads HF token: masked on TTY, silent when piped.
pub fn read_stdin_token(replacing: bool) -> Result<String> {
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

/// Checked before prompting, so tokens aren't pasted in vain.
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
    // SAFETY: live stdin console handle, writable `orig_mode`.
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
            // SAFETY: restores saved mode on the same console handle.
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

/// Raw-mode masked line reader: echoes `*`, ignores ANSI escapes.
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

        // Handles Backspace, Ctrl-U/C/D. Skips bracketed paste markers.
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
            // Service-owned 0600, unreadable directly when daemon is stopped.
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

/// Removes `<state>/hf_token`. `true` if it existed.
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
mod models_cli_test;

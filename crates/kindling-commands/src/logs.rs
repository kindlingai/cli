use crate::local_state::{load_local_config, load_persisted_desired};
use crate::paths::{InstallMode, Paths};
use crate::proto::LocalStatus;
use crate::recipe::{effective_model_name, validate_recipe};
use anyhow::{Context, Result, bail};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::watch;

const TAIL_CHUNK_BYTES: usize = 16 * 1024;
const DEFAULT_FOLLOW_POLL: Duration = Duration::from_millis(200);

#[derive(Debug, Clone, PartialEq, Eq)]
struct InstanceCandidate {
    pub instance_id: String,
    pub model_name: Option<String>,
    pub catalog_id: Option<String>,
}

impl InstanceCandidate {
    fn describe(&self) -> String {
        match (&self.model_name, &self.catalog_id) {
            (Some(model), Some(cat)) if model != cat => {
                format!("{} ({model}, {cat})", self.instance_id)
            }
            (Some(model), _) => format!("{} ({model})", self.instance_id),
            (None, Some(cat)) => format!("{} ({cat})", self.instance_id),
            (None, None) => self.instance_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLogTarget {
    pub instance_id: String,
    pub display_name: String,
    pub log_path: PathBuf,
}

/// Last `max_lines` lines (UTF-8 safe) and file length.
fn read_tail_lines(path: &Path, max_lines: usize) -> Result<(Vec<String>, u64)> {
    let mut file =
        File::open(path).with_context(|| format!("failed to open log file {}", path.display()))?;
    let file_len = file
        .metadata()
        .with_context(|| format!("failed to stat log file {}", path.display()))?
        .len();

    if file_len == 0 || max_lines == 0 {
        return Ok((Vec::new(), file_len));
    }

    // Read backward until `max_lines` plus one newline, or start.
    let mut pos = file_len;
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut newline_count = 0usize;
    let mut total_bytes = 0usize;

    while pos > 0 {
        let to_read = (pos as usize).min(TAIL_CHUNK_BYTES);
        pos -= to_read as u64;
        file.seek(SeekFrom::Start(pos))?;
        let mut buf = vec![0u8; to_read];
        file.read_exact(&mut buf)?;

        // Count newlines, ignoring a trailing one at EOF.
        let count_slice = if total_bytes == 0 && buf.last() == Some(&b'\n') {
            &buf[..buf.len() - 1]
        } else {
            &buf[..]
        };
        newline_count += count_slice.iter().filter(|&&b| b == b'\n').count();
        total_bytes += buf.len();
        chunks.push(buf);

        if newline_count >= max_lines {
            break;
        }
    }

    let mut raw = Vec::with_capacity(total_bytes);
    for chunk in chunks.into_iter().rev() {
        raw.extend_from_slice(&chunk);
    }

    // Strip one trailing newline to avoid a blank line.
    if raw.last() == Some(&b'\n') {
        raw.pop();
    }

    // Find the byte offset of the last `max_lines` lines.
    let start_idx = if newline_count >= max_lines {
        let mut seen = 0usize;
        let mut found = 0usize;
        for (idx, &b) in raw.iter().enumerate().rev() {
            if b == b'\n' {
                seen += 1;
                if seen == max_lines {
                    found = idx + 1;
                    break;
                }
            }
        }
        found
    } else {
        0
    };

    let text = String::from_utf8_lossy(&raw[start_idx..]);
    let lines: Vec<String> = text
        .split('\n')
        .map(|l| l.strip_suffix('\r').unwrap_or(l).to_string())
        .collect();

    Ok((lines, file_len))
}

/// Candidates from `desired.json`, live status and instance dirs.
fn collect_instance_candidates(
    paths: &Paths,
    live_status: Option<&LocalStatus>,
) -> Vec<InstanceCandidate> {
    let mut by_id: BTreeMap<String, InstanceCandidate> = BTreeMap::new();

    if let Some(persisted) = load_persisted_desired(paths) {
        for inst in &persisted.desired.instances {
            let model_name = match validate_recipe(crate::local_state::pinned_recipe(inst)) {
                Ok(validated) => effective_model_name(inst, &validated),
                Err(_) => inst
                    .knobs
                    .served_model_name
                    .clone()
                    .unwrap_or_else(|| inst.catalog_id.clone()),
            };
            by_id.insert(
                inst.instance_id.clone(),
                InstanceCandidate {
                    instance_id: inst.instance_id.clone(),
                    model_name: Some(model_name),
                    catalog_id: Some(inst.catalog_id.clone()),
                },
            );
        }
    }

    if let Ok(Some(local_cfg)) = load_local_config(paths) {
        for inst in &local_cfg.instances {
            by_id
                .entry(inst.id.clone())
                .or_insert_with(|| InstanceCandidate {
                    instance_id: inst.id.clone(),
                    model_name: Some(inst.model_name.clone()),
                    catalog_id: inst.recipe_source.clone(),
                });
        }
    }

    if let Some(status) = live_status {
        for inst in &status.instances {
            by_id
                .entry(inst.instance_id.clone())
                .or_insert_with(|| InstanceCandidate {
                    instance_id: inst.instance_id.clone(),
                    model_name: None,
                    catalog_id: None,
                });
        }
    }

    if let Ok(entries) = fs::read_dir(paths.instances_dir()) {
        for entry in entries.flatten() {
            let p = entry.path();
            if !p.is_dir() {
                continue;
            }
            if let Some(id) = entry.file_name().to_str() {
                by_id
                    .entry(id.to_string())
                    .or_insert_with(|| InstanceCandidate {
                        instance_id: id.to_string(),
                        model_name: None,
                        catalog_id: None,
                    });
            }
        }
    }

    by_id.into_values().collect()
}

/// Resolves a log `target`: ID, model, catalog or prefix.
pub fn resolve_target(
    paths: &Paths,
    target: &str,
    live_status: Option<&LocalStatus>,
) -> Result<ResolvedLogTarget> {
    let needle = target.trim();
    if needle.is_empty() {
        bail!("log target must not be empty");
    }

    let candidates = collect_instance_candidates(paths, live_status);
    let needle_lower = needle.to_ascii_lowercase();

    let pick = |matches: Vec<&InstanceCandidate>| -> Result<Option<ResolvedLogTarget>> {
        match matches.len() {
            0 => Ok(None),
            1 => {
                let c = matches[0];
                Ok(Some(ResolvedLogTarget {
                    instance_id: c.instance_id.clone(),
                    display_name: c.describe(),
                    log_path: paths.instance_log_file(&c.instance_id),
                }))
            }
            _ => {
                let list: Vec<String> = matches.iter().map(|c| c.describe()).collect();
                bail!(
                    "ambiguous target '{needle}'; matches multiple instances:\n  {}",
                    list.join("\n  ")
                );
            }
        }
    };

    // 1. Exact instance_id match.
    let exact_id: Vec<&InstanceCandidate> = candidates
        .iter()
        .filter(|c| c.instance_id == needle)
        .collect();
    if let Some(found) = pick(exact_id)? {
        return Ok(found);
    }

    // 2. Exact served_model_name match (case-insensitive).
    let exact_model: Vec<&InstanceCandidate> = candidates
        .iter()
        .filter(|c| {
            c.model_name
                .as_deref()
                .is_some_and(|m| m.to_ascii_lowercase() == needle_lower)
        })
        .collect();
    if let Some(found) = pick(exact_model)? {
        return Ok(found);
    }

    // 3. Exact catalog_id match (case-insensitive).
    let exact_catalog: Vec<&InstanceCandidate> = candidates
        .iter()
        .filter(|c| {
            c.catalog_id
                .as_deref()
                .is_some_and(|cat| cat.to_ascii_lowercase() == needle_lower)
        })
        .collect();
    if let Some(found) = pick(exact_catalog)? {
        return Ok(found);
    }

    // 4. Unique prefix match on instance_id, served_model_name, or catalog_id.
    let prefix_matches: Vec<&InstanceCandidate> = candidates
        .iter()
        .filter(|c| {
            c.instance_id
                .to_ascii_lowercase()
                .starts_with(&needle_lower)
                || c.model_name
                    .as_deref()
                    .is_some_and(|m| m.to_ascii_lowercase().starts_with(&needle_lower))
                || c.catalog_id
                    .as_deref()
                    .is_some_and(|cat| cat.to_ascii_lowercase().starts_with(&needle_lower))
        })
        .collect();
    if let Some(found) = pick(prefix_matches)? {
        return Ok(found);
    }

    if candidates.is_empty() {
        bail!(
            "no instance matching '{needle}' found in {}",
            paths.root().display()
        );
    }
    let avail: Vec<String> = candidates.iter().map(InstanceCandidate::describe).collect();
    bail!(
        "no instance matching '{needle}'. Available instances:\n  {}",
        avail.join("\n  ")
    );
}

/// Streams appended bytes until shutdown, handling truncation/rotation.
async fn follow_log_file<W: Write>(
    path: &Path,
    start_offset: u64,
    writer: &mut W,
    poll_interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut offset = start_offset;
    let mut buf = [0u8; 8192];

    loop {
        if let Ok(mut file) = File::open(path)
            && let Ok(meta) = file.metadata()
        {
            let len = meta.len();
            if len < offset {
                // File was truncated or rotated.
                offset = 0;
            }
            if len > offset && file.seek(SeekFrom::Start(offset)).is_ok() {
                loop {
                    match file.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            writer.write_all(&buf[..n])?;
                            offset += n as u64;
                        }
                        Err(_) => break,
                    }
                }
                writer.flush()?;
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(poll_interval) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    Ok(())
}

/// Prints the last `lines`, optionally following until Ctrl-C.
pub async fn stream_log_file(path: &Path, lines: usize, follow: bool) -> Result<()> {
    let (tail, offset) = read_tail_lines(path, lines)?;
    let stdout = io::stdout();
    let mut out = stdout.lock();
    for line in &tail {
        writeln!(out, "{line}")?;
    }
    out.flush()?;

    if !follow {
        return Ok(());
    }

    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });

    follow_log_file(path, offset, &mut out, DEFAULT_FOLLOW_POLL, rx).await
}

/// Linux fallback without `daemon.log`: the service's `journalctl`.
#[cfg(target_os = "linux")]
pub fn run_journalctl_fallback(mode: InstallMode, lines: usize, follow: bool) -> Result<()> {
    use std::process::Command;

    let mut cmd = Command::new("journalctl");
    if mode == InstallMode::User {
        cmd.arg("--user");
    }
    cmd.args(["-u", "kindling", "--no-pager", "-n"])
        .arg(lines.to_string());
    if follow {
        cmd.arg("-f");
    }
    let hint = "For `kindling system daemon run`, check the terminal or container logs. For model logs, use `kindling logs <id>`.";
    let status = cmd
        .status()
        .with_context(|| format!("daemon.log not found and failed to run journalctl. {hint}"))?;
    if !status.success() {
        bail!("daemon.log not found and journalctl exited with status {status}. {hint}");
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn run_journalctl_fallback(_mode: InstallMode, _lines: usize, _follow: bool) -> Result<()> {
    bail!("daemon log not found")
}

#[cfg(test)]
mod logs_test;

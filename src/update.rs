// shortcut: canary only, add boot-health rollback before fleet grows

use crate::components::{self, COMPONENT_TESSERAX, is_supported_component_backend};
use crate::install_origin::{InstallOrigin, detect_install_origin};
use crate::machine::detect_backend_native;
use crate::paths::{KINDLING_BIN, Paths, TESSERAX_BIN, create_mode, swap_dir_link};
use crate::proto::UpdateSpec;
use crate::proxy::IdleTracker;
use crate::supervisor::Supervisor;
use crate::{DAEMON_VERSION, resolve_installed_tesserax_version};
use anyhow::{Context, Result, bail};
use flate2::read::GzDecoder;
pub use kindling_components::update::{
    LEGACY_ED25519_PUBKEY, ML_DSA_87_PUBKEY_LEN, RELEASE_MLDSA87_PUBKEYS_RAW, ReleaseKeyring,
    SignatureAlgorithm, current_platform, decode_hex_32, derive_mldsa87_pubkey, release_keyring,
    sign_manifest_mldsa87, verify_manifest_signature,
};
use kindling_components::update::{validate_asset_url, verify_sha256_hex};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Cursor;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tar::Archive;
use tokio::sync::watch;

pub(crate) const IDLE_WINDOW: Duration = Duration::from_secs(600);

const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(5);
const RETRY_DELAY_ON_ERROR: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseManifest {
    pub version: String,
    #[serde(default)]
    pub tesserax_version: String,
    pub assets: BTreeMap<String, ReleaseAsset>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseAsset {
    pub url: String,
    pub sha256: String,
}

fn is_safe_version_name(ver: &str) -> bool {
    if ver.is_empty() || ver.starts_with('.') || ver.contains("..") {
        return false;
    }
    ver.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'+'))
}

pub fn resolve_channel(channel: Option<&str>) -> Result<&'static str> {
    match channel.map(str::trim).filter(|s| !s.is_empty()) {
        None | Some("stable") => Ok("stable"),
        Some("canary") => Ok("canary"),
        Some(other) => bail!("unsupported update channel: {other}"),
    }
}

pub fn semver_gt(candidate: &str, current: &str) -> Result<bool> {
    let cand = semver::Version::parse(candidate.trim().trim_start_matches('v'))
        .with_context(|| format!("invalid candidate semver `{candidate}`"))?;
    let cur = semver::Version::parse(current.trim().trim_start_matches('v'))
        .with_context(|| format!("invalid current semver `{current}`"))?;
    Ok(cand > cur)
}

/// Verifies signature, exact version match and strict semver increase.
fn parse_and_validate_manifest(
    manifest_bytes: &[u8],
    sig_b64: &str,
    keyring: &ReleaseKeyring,
    expected_version: &str,
    current_version: &str,
) -> Result<ReleaseManifest> {
    verify_manifest_signature(manifest_bytes, sig_b64, keyring)?;

    let manifest: ReleaseManifest =
        serde_json::from_slice(manifest_bytes).context("failed to parse release manifest JSON")?;

    if !is_safe_version_name(&manifest.version) {
        bail!("invalid version string in manifest: {}", manifest.version);
    }
    if manifest.version != expected_version {
        bail!(
            "manifest version `{}` does not match requested update version `{expected_version}`",
            manifest.version
        );
    }
    if !semver_gt(&manifest.version, current_version)? {
        bail!(
            "manifest version `{}` is not strictly greater than running version `{current_version}`",
            manifest.version
        );
    }

    Ok(manifest)
}

/// Only regular top-level `kindling` (+ legacy `tesserax`) files.
pub fn unpack_and_stage_version(
    paths: &Paths,
    version: &str,
    tarball_bytes: &[u8],
) -> Result<PathBuf> {
    if !is_safe_version_name(version) {
        bail!("unsafe version directory name: {version}");
    }

    let versions_dir = paths.versions_dir();
    fs::create_dir_all(&versions_dir)?;

    let stage_dir = versions_dir.join(format!(".{version}.{}.stage", std::process::id()));
    let _ = fs::remove_dir_all(&stage_dir);
    fs::create_dir_all(&stage_dir)?;

    let res = unpack_tarball_into(tarball_bytes, &stage_dir);
    if let Err(err) = res {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(err);
    }

    let dest_dir = versions_dir.join(version);
    if dest_dir.exists() {
        let _ = fs::remove_dir_all(&dest_dir);
    }
    if let Err(err) = fs::rename(&stage_dir, &dest_dir) {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(err)
            .with_context(|| format!("failed to move staged version to {}", dest_dir.display()));
    }

    Ok(dest_dir)
}

fn unpack_tarball_into(tarball_bytes: &[u8], stage_dir: &Path) -> Result<()> {
    let gz = GzDecoder::new(Cursor::new(tarball_bytes));
    let mut archive = Archive::new(gz);
    let entries = archive
        .entries()
        .context("failed to read release tar entries")?;

    let mut saw_kindling = false;

    for entry_res in entries {
        let mut entry = entry_res.context("corrupt tar entry")?;
        if !entry.header().entry_type().is_file() {
            bail!("unexpected non-file entry in release archive");
        }
        let rel_path = entry.path().context("invalid entry path in archive")?;
        let name = safe_top_name(&rel_path)?;
        saw_kindling |= name == KINDLING_BIN;

        let out_path = stage_dir.join(name);
        let mut opts = OpenOptions::new();
        opts.create(true).write(true).truncate(true);
        create_mode(&mut opts, 0o755);
        let mut out_file = opts
            .open(&out_path)
            .with_context(|| format!("failed to create {}", out_path.display()))?;
        std::io::copy(&mut entry, &mut out_file)
            .with_context(|| format!("failed to write {}", out_path.display()))?;
        out_file.sync_all()?;
    }

    if !saw_kindling {
        bail!("release archive must contain a `kindling` binary");
    }

    Ok(())
}

fn safe_top_name(path: &Path) -> Result<&'static str> {
    let mut comps = Vec::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => continue,
            Component::Normal(os) => {
                let s = os.to_str().context("non-UTF-8 path in release archive")?;
                comps.push(s);
            }
            Component::RootDir | Component::Prefix(_) | Component::ParentDir => {
                bail!("unsafe path component in release archive");
            }
        }
    }
    if comps.len() != 1 {
        bail!("release archive entries must be top-level files");
    }
    match comps[0] {
        n if n == KINDLING_BIN => Ok(KINDLING_BIN),
        n if n == TESSERAX_BIN => Ok(TESSERAX_BIN),
        other => bail!("unexpected file `{other}` in release archive"),
    }
}

/// Repoints `current`, keeping only the new and previous versions.
pub fn repoint_current_and_prune(paths: &Paths, new_version: &str) -> Result<()> {
    if !is_safe_version_name(new_version) {
        bail!("unsafe version name: {new_version}");
    }

    let current_link = paths.current_dir();
    let previous_version = read_current_version(&current_link);

    swap_dir_link(&current_link, &Path::new("versions").join(new_version)).with_context(|| {
        format!(
            "failed to atomically swap {} -> versions/{new_version}",
            current_link.display()
        )
    })?;

    // Keep new_version and previous_version. Prune all older directories under versions/.
    if let Ok(entries) = fs::read_dir(paths.versions_dir()) {
        for entry in entries.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if name == new_version || previous_version.as_deref() == Some(name.as_str()) {
                continue;
            }
            let path = entry.path();
            if path.is_dir() {
                let _ = fs::remove_dir_all(&path);
            } else {
                let _ = fs::remove_file(&path);
            }
        }
    }

    Ok(())
}

fn read_current_version(current_link: &Path) -> Option<String> {
    let target = fs::read_link(current_link).ok()?;
    target
        .file_name()
        .and_then(|n| n.to_str())
        .map(str::to_string)
}

/// Full offline-testable verification, unpacking, atomic symlink swap, and pruning pipeline.
#[allow(clippy::too_many_arguments)]
pub fn apply_verified_update(
    paths: &Paths,
    manifest_bytes: &[u8],
    sig_b64: &str,
    keyring: &ReleaseKeyring,
    expected_version: &str,
    current_version: &str,
    platform: &str,
    tarball_bytes: &[u8],
) -> Result<ReleaseManifest> {
    let manifest = parse_and_validate_manifest(
        manifest_bytes,
        sig_b64,
        keyring,
        expected_version,
        current_version,
    )?;

    let asset = manifest
        .assets
        .get(platform)
        .with_context(|| format!("release manifest has no asset for platform `{platform}`"))?;

    verify_sha256_hex(tarball_bytes, &asset.sha256)?;
    unpack_and_stage_version(paths, &manifest.version, tarball_bytes)?;
    repoint_current_and_prune(paths, &manifest.version)?;
    Ok(manifest)
}

/// Waits for `window` idle. False if shutdown or update changes.
pub async fn wait_until_idle(
    idle: &IdleTracker,
    window: Duration,
    poll_interval: Duration,
    update_rx: &mut watch::Receiver<Option<UpdateSpec>>,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        if *shutdown.borrow() {
            return false;
        }
        if idle.is_idle_for(window) {
            return true;
        }
        let remaining = window.saturating_sub(idle.idle_duration());
        let sleep_dur = remaining.min(poll_interval).max(Duration::from_millis(10));
        tokio::select! {
            _ = tokio::time::sleep(sleep_dur) => {}
            _ = update_rx.changed() => {
                // Caller re-reads the directive (cancelled, or `now: true`).
                return false;
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return false;
                }
            }
        }
    }
}

/// Downloads, verifies, and installs the release update from `<portal_url>/dl/<channel>/`.
#[allow(clippy::too_many_arguments)]
async fn download_and_install_update(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    spec: &UpdateSpec,
    keyring: &ReleaseKeyring,
    current_version: &str,
    platform: &str,
) -> Result<ReleaseManifest> {
    let channel = resolve_channel(spec.channel.as_deref())?;
    let base = portal_url.trim_end_matches('/');
    let manifest_url = format!("{base}/dl/{channel}/manifest.json");
    let sig_url = format!("{base}/dl/{channel}/manifest.json.sig");

    let manifest_bytes = client
        .get(&manifest_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {manifest_url}"))?
        .error_for_status()
        .with_context(|| format!("non-success status from {manifest_url}"))?
        .bytes()
        .await?;

    let sig_b64 = client
        .get(&sig_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {sig_url}"))?
        .error_for_status()
        .with_context(|| format!("non-success status from {sig_url}"))?
        .text()
        .await?;

    // Verify signature and version BEFORE downloading the large tarball.
    let manifest = parse_and_validate_manifest(
        &manifest_bytes,
        &sig_b64,
        keyring,
        &spec.version,
        current_version,
    )?;

    let asset = manifest
        .assets
        .get(platform)
        .with_context(|| format!("release manifest has no asset for platform `{platform}`"))?;
    validate_asset_url(&asset.url)?;

    let tarball_bytes = client
        .get(&asset.url)
        .send()
        .await
        .with_context(|| format!("failed to fetch release asset {}", asset.url))?
        .error_for_status()
        .with_context(|| format!("non-success status from {}", asset.url))?
        .bytes()
        .await?;

    apply_verified_update(
        paths,
        &manifest_bytes,
        &sig_b64,
        keyring,
        &spec.version,
        current_version,
        platform,
        &tarball_bytes,
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliUpdateOutcome {
    PackageManager {
        origin: InstallOrigin,
        upgrade_command: &'static str,
        current_version: String,
        latest_version: Option<String>,
    },
    ExternallyManaged {
        current_version: String,
        latest_version: Option<String>,
    },
    UpToDate {
        current_version: String,
        latest_version: String,
    },
    UpdateAvailable {
        current_version: String,
        latest_version: String,
    },
    Updated {
        previous_version: String,
        new_version: String,
    },
}

/// Fetches and verifies the channel's latest release manifest.
async fn fetch_latest_manifest(
    client: &Client,
    portal_url: &str,
    channel: &str,
    keyring: &ReleaseKeyring,
) -> Result<(Vec<u8>, String, ReleaseManifest)> {
    let channel = resolve_channel(Some(channel))?;
    let base = portal_url.trim_end_matches('/');
    let manifest_url = format!("{base}/dl/{channel}/manifest.json");
    let sig_url = format!("{base}/dl/{channel}/manifest.json.sig");

    let manifest_bytes = client
        .get(&manifest_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {manifest_url}"))?
        .error_for_status()
        .with_context(|| format!("non-success status from {manifest_url}"))?
        .bytes()
        .await?
        .to_vec();

    let sig_b64 = client
        .get(&sig_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {sig_url}"))?
        .error_for_status()
        .with_context(|| format!("non-success status from {sig_url}"))?
        .text()
        .await?;

    verify_manifest_signature(&manifest_bytes, &sig_b64, keyring)?;
    let manifest: ReleaseManifest =
        serde_json::from_slice(&manifest_bytes).context("failed to parse release manifest JSON")?;
    if !is_safe_version_name(&manifest.version) {
        bail!("invalid version string in manifest: {}", manifest.version);
    }

    Ok((manifest_bytes, sig_b64, manifest))
}

/// `kindling update`. Never overwrites Homebrew, npm or external binaries.
#[allow(clippy::too_many_arguments)]
pub async fn run_cli_update(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    origin: InstallOrigin,
    channel: Option<&str>,
    check_only: bool,
    keyring: &ReleaseKeyring,
    current_version: &str,
    platform: &str,
) -> Result<CliUpdateOutcome> {
    let resolved_channel = resolve_channel(channel)?;

    if let Some(upgrade_command) = origin.upgrade_command() {
        let latest_version = fetch_latest_manifest(client, portal_url, resolved_channel, keyring)
            .await
            .ok()
            .map(|(_, _, m)| m.version);
        return Ok(CliUpdateOutcome::PackageManager {
            origin,
            upgrade_command,
            current_version: current_version.to_string(),
            latest_version,
        });
    }

    if !origin.is_self_managed() {
        let latest_version = fetch_latest_manifest(client, portal_url, resolved_channel, keyring)
            .await
            .ok()
            .map(|(_, _, m)| m.version);
        return Ok(CliUpdateOutcome::ExternallyManaged {
            current_version: current_version.to_string(),
            latest_version,
        });
    }

    let (manifest_bytes, sig_b64, manifest) =
        fetch_latest_manifest(client, portal_url, resolved_channel, keyring).await?;

    if !semver_gt(&manifest.version, current_version)? {
        return Ok(CliUpdateOutcome::UpToDate {
            current_version: current_version.to_string(),
            latest_version: manifest.version,
        });
    }

    if check_only {
        return Ok(CliUpdateOutcome::UpdateAvailable {
            current_version: current_version.to_string(),
            latest_version: manifest.version,
        });
    }

    let asset = manifest
        .assets
        .get(platform)
        .with_context(|| format!("release manifest has no asset for platform `{platform}`"))?;
    validate_asset_url(&asset.url)?;

    let tarball_bytes = client
        .get(&asset.url)
        .send()
        .await
        .with_context(|| format!("failed to fetch release asset {}", asset.url))?
        .error_for_status()
        .with_context(|| format!("non-success status from {}", asset.url))?
        .bytes()
        .await?;

    let applied = apply_verified_update(
        paths,
        &manifest_bytes,
        &sig_b64,
        keyring,
        &manifest.version,
        current_version,
        platform,
        &tarball_bytes,
    )?;

    Ok(CliUpdateOutcome::Updated {
        previous_version: current_version.to_string(),
        new_version: applied.version,
    })
}

mod watcher;
pub use watcher::*;

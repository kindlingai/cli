// shortcut: no automatic rollback; staged by canary channel, add boot-health rollback before the fleet is large

use crate::components::{self, COMPONENT_TESSERAX, is_supported_component_backend};
use crate::install_origin::{InstallOrigin, detect_install_origin};
use crate::machine::detect_backend_native;
use crate::paths::Paths;
use crate::proto::UpdateSpec;
use crate::proxy::IdleTracker;
use crate::supervisor::Supervisor;
use crate::{DAEMON_VERSION, resolve_installed_tesserax_version};
use anyhow::{Context, Result, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use flate2::read::GzDecoder;
use ml_dsa::{
    EncodedVerifyingKey, Keypair, MlDsa87, Seed, Signature as MlDsaSignature,
    SigningKey as MlDsaSigningKey, VerifyingKey as MlDsaVerifyingKey,
};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Cursor;
use std::os::unix::fs::{OpenOptionsExt, symlink};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tar::Archive;
use tokio::sync::watch;

pub const ML_DSA_87_PUBKEY_LEN: usize = 2592;
pub const ML_DSA_87_SIG_LEN: usize = 4627;
pub const ML_DSA_87_SIG_PREFIX: &str = "ml-dsa-87:";

pub const LEGACY_ED25519_PUBKEY: &[u8; 32] = include_bytes!("../release.pub");
pub const RELEASE_MLDSA87_PUBKEYS_RAW: &[u8] = include_bytes!("../release-mldsa87.pub");
pub const IDLE_WINDOW: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignatureAlgorithm {
    MlDsa87,
    Ed25519,
}

impl SignatureAlgorithm {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MlDsa87 => "ml-dsa-87",
            Self::Ed25519 => "ed25519",
        }
    }
}

/// Set of trusted verifying keys accepted for release and component manifests.
/// Accepts multiple ML-DSA-87 keys (for seamless rotation) plus optional legacy Ed25519 keys
/// during the PQC cutover bridge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseKeyring {
    pub mldsa87: Vec<Box<[u8; ML_DSA_87_PUBKEY_LEN]>>,
    pub ed25519: Vec<[u8; 32]>,
}

impl ReleaseKeyring {
    pub fn embedded() -> Self {
        Self::from_raw_bytes(RELEASE_MLDSA87_PUBKEYS_RAW, LEGACY_ED25519_PUBKEY)
            .expect("embedded release public keys must have valid byte lengths")
    }

    pub fn from_raw_bytes(mldsa87_raw: &[u8], ed25519_raw: &[u8]) -> Result<Self> {
        let (mldsa_chunks, mldsa_rem) = mldsa87_raw.as_chunks::<ML_DSA_87_PUBKEY_LEN>();
        if !mldsa_rem.is_empty() {
            bail!(
                "invalid ML-DSA-87 pubkey bundle length {} (must be a multiple of {ML_DSA_87_PUBKEY_LEN})",
                mldsa87_raw.len()
            );
        }
        let (ed_chunks, ed_rem) = ed25519_raw.as_chunks::<32>();
        if !ed_rem.is_empty() {
            bail!(
                "invalid Ed25519 pubkey bundle length {} (must be a multiple of 32)",
                ed25519_raw.len()
            );
        }

        let mldsa87 = mldsa_chunks.iter().map(|k| Box::new(*k)).collect();
        let ed25519 = ed_chunks.to_vec();

        Ok(Self { mldsa87, ed25519 })
    }

    pub fn from_mldsa87(pubkeys: Vec<Box<[u8; ML_DSA_87_PUBKEY_LEN]>>) -> Self {
        Self {
            mldsa87: pubkeys,
            ed25519: Vec::new(),
        }
    }

    pub fn from_ed25519(pubkey: [u8; 32]) -> Self {
        Self {
            mldsa87: Vec::new(),
            ed25519: vec![pubkey],
        }
    }
}

static EMBEDDED_KEYRING: LazyLock<ReleaseKeyring> = LazyLock::new(ReleaseKeyring::embedded);

pub fn release_keyring() -> &'static ReleaseKeyring {
    &EMBEDDED_KEYRING
}

/// Deterministically derives a FIPS 204 ML-DSA-87 public key (2,592 bytes) from a 32-byte seed.
pub fn derive_mldsa87_pubkey(seed: &[u8; 32]) -> Box<[u8; ML_DSA_87_PUBKEY_LEN]> {
    let sk = MlDsaSigningKey::<MlDsa87>::from_seed(&Seed::from(*seed));
    let encoded = sk.verifying_key().encode();
    let mut out = Box::new([0u8; ML_DSA_87_PUBKEY_LEN]);
    out.copy_from_slice(encoded.as_slice());
    out
}

/// Signs raw `manifest_bytes` deterministically with FIPS 204 ML-DSA-87 and formats as
/// `ml-dsa-87:<base64>\n`.
pub fn sign_manifest_mldsa87(seed: &[u8; 32], manifest_bytes: &[u8]) -> String {
    let sk = MlDsaSigningKey::<MlDsa87>::from_seed(&Seed::from(*seed));
    let sig = ml_dsa::Signer::sign(&sk, manifest_bytes);
    let encoded = sig.encode();
    format!(
        "{ML_DSA_87_SIG_PREFIX}{}\n",
        STANDARD.encode(encoded.as_slice())
    )
}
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

pub fn current_platform() -> Result<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Ok("linux-x64"),
        ("linux", "aarch64") => Ok("linux-arm64"),
        ("macos", "aarch64") => Ok("darwin-arm64"),
        ("windows", "x86_64") => Ok("windows-x64"),
        (os, arch) => bail!("unsupported platform for self-update: {os}-{arch}"),
    }
}

pub fn is_safe_version_name(ver: &str) -> bool {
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

/// Verifies a manifest signature (`ml-dsa-87:<base64>` or legacy raw 64-byte base64 Ed25519)
/// over the exact raw `manifest_bytes` against any trusted key in `keyring`.
pub fn verify_manifest_signature(
    manifest_bytes: &[u8],
    sig_text: &str,
    keyring: &ReleaseKeyring,
) -> Result<SignatureAlgorithm> {
    let trimmed = sig_text.trim();
    if let Some(b64) = trimmed.strip_prefix(ML_DSA_87_SIG_PREFIX) {
        if keyring.mldsa87.is_empty() {
            bail!("manifest has ML-DSA-87 signature, but no ML-DSA-87 release keys are configured");
        }
        let sig_raw = STANDARD
            .decode(b64.trim())
            .context("failed to decode base64 ML-DSA-87 manifest signature")?;
        let sig = MlDsaSignature::<MlDsa87>::try_from(sig_raw.as_slice()).map_err(|_| {
            anyhow::anyhow!(
                "invalid ML-DSA-87 manifest signature (expected {ML_DSA_87_SIG_LEN} bytes, got {})",
                sig_raw.len()
            )
        })?;
        for pubkey_bytes in &keyring.mldsa87 {
            let enc = EncodedVerifyingKey::<MlDsa87>::try_from(pubkey_bytes.as_slice())
                .map_err(|_| anyhow::anyhow!("invalid ML-DSA-87 public key"))?;
            let vk = MlDsaVerifyingKey::<MlDsa87>::decode(&enc);
            if ml_dsa::Verifier::verify(&vk, manifest_bytes, &sig).is_ok() {
                return Ok(SignatureAlgorithm::MlDsa87);
            }
        }
        bail!("manifest ML-DSA-87 signature verification failed");
    }

    if keyring.ed25519.is_empty() {
        bail!("manifest has legacy Ed25519 signature, but no Ed25519 release keys are trusted");
    }
    let sig_raw = STANDARD
        .decode(trimmed)
        .context("failed to decode base64 manifest signature")?;
    let sig = Signature::from_slice(&sig_raw).context("manifest signature must be 64 bytes")?;
    for pubkey_bytes in &keyring.ed25519 {
        let key = VerifyingKey::from_bytes(pubkey_bytes).context("invalid Ed25519 public key")?;
        if key.verify(manifest_bytes, &sig).is_ok() {
            return Ok(SignatureAlgorithm::Ed25519);
        }
    }
    bail!("manifest Ed25519 signature verification failed")
}

/// Verifies signature, parses manifest JSON, checks exact version match and strict semver increase.
pub fn parse_and_validate_manifest(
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

/// Verifies SHA-256 of `data` against a 64-hex-char string using constant-time comparison.
pub fn verify_sha256_hex(data: &[u8], expected_hex: &str) -> Result<()> {
    let expected = decode_hex_32(expected_hex.trim())
        .context("invalid sha256 hex digest in release manifest")?;
    let actual: [u8; 32] = Sha256::digest(data).into();
    if bool::from(actual.ct_eq(&expected)) {
        Ok(())
    } else {
        bail!("release asset sha256 mismatch")
    }
}

pub fn decode_hex_32(s: &str) -> Result<[u8; 32]> {
    if s.len() != 64 {
        bail!("expected 64 hex chars, got {}", s.len());
    }
    let bytes = s.as_bytes();
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2]).context("non-hex digit")?;
        let lo = hex_nibble(bytes[i * 2 + 1]).context("non-hex digit")?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Unpacks a verified `.tar.gz` release archive into a temporary staging dir and moves it
/// into `<state>/versions/<version>/`. Supports both slim (`kindling` only) and legacy bundled
/// (`kindling` + `tesserax`) archives. Only regular top-level files `kindling` and optional
/// `tesserax` are allowed.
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
        let name = extract_safe_top_level_name(&rel_path)?;
        match name {
            "kindling" => saw_kindling = true,
            "tesserax" => {}
            other => bail!("unexpected file `{other}` in release archive"),
        }

        let out_path = stage_dir.join(name);
        let mut out_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o755)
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

fn extract_safe_top_level_name(path: &Path) -> Result<&'static str> {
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
        "kindling" => Ok("kindling"),
        "tesserax" => Ok("tesserax"),
        other => bail!("unexpected file `{other}` in release archive"),
    }
}

/// Atomically repoints `<state>/current` to `versions/<new_version>`, keeps the previous
/// version directory (if any), and deletes older version directories.
pub fn repoint_current_and_prune(paths: &Paths, new_version: &str) -> Result<()> {
    if !is_safe_version_name(new_version) {
        bail!("unsafe version name: {new_version}");
    }

    let current_link = paths.current_dir();
    let previous_version = read_current_version(&current_link);

    let tmp_link = paths
        .root()
        .join(format!(".current.{}.tmp", std::process::id()));
    let _ = fs::remove_file(&tmp_link);
    symlink(format!("versions/{new_version}"), &tmp_link)
        .with_context(|| format!("failed to create temp symlink {}", tmp_link.display()))?;
    if let Err(err) = fs::rename(&tmp_link, &current_link) {
        let _ = fs::remove_file(&tmp_link);
        return Err(err).with_context(|| {
            format!(
                "failed to atomically swap {} -> versions/{new_version}",
                current_link.display()
            )
        });
    }

    // Keep new_version and previous_version; prune all older directories under versions/.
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

/// Waits until `idle` has had zero in-flight requests for `window`.
/// Returns `true` when ready to update, or `false` if interrupted by `shutdown` or `update_rx` change.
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
                // Re-evaluate directive in caller (e.g., cancelled or upgraded to `now: true`).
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

pub fn validate_asset_url(url: &str) -> Result<()> {
    if url.starts_with("https://") {
        return Ok(());
    }
    #[cfg(debug_assertions)]
    if url.starts_with("http://127.0.0.1") || url.starts_with("http://localhost") {
        return Ok(());
    }
    bail!("release asset URL must use https:// (got `{url}`)")
}

/// Downloads, verifies, and installs the release update from `<portal_url>/dl/<channel>/`.
#[allow(clippy::too_many_arguments)]
pub async fn download_and_install_update(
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

/// Fetches and Ed25519-verifies the latest release manifest for `channel` from `portal_url`.
pub async fn fetch_latest_manifest(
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

/// Origin-aware CLI update handler for `kindling update`.
/// Never overwrites Homebrew, npm, or externally-managed binaries.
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

/// Watches update directives emitted by the sync loop, waits for idle unless `now`,
/// applies the verified update, stops running instances, and triggers clean daemon exit 0.
/// For package-manager or externally-managed installs, binary self-replacement is skipped while
/// signed `<state>/components/` updates remain active.
#[allow(clippy::too_many_arguments)]
pub async fn run_update_watcher(
    client: Client,
    portal_url: String,
    paths: Paths,
    backend: String,
    current_tesserax_version: String,
    supervisor: Arc<Supervisor>,
    idle: Arc<IdleTracker>,
    update_rx: watch::Receiver<Option<UpdateSpec>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let origin = detect_install_origin(&paths);
    run_update_watcher_full(
        client,
        portal_url,
        paths,
        origin,
        backend,
        current_tesserax_version,
        None,
        supervisor,
        idle,
        release_keyring().clone(),
        DAEMON_VERSION.to_string(),
        IDLE_WINDOW,
        IDLE_POLL_INTERVAL,
        update_rx,
        shutdown_tx,
        shutdown_rx,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn run_update_watcher_with_config(
    client: Client,
    portal_url: String,
    paths: Paths,
    supervisor: Arc<Supervisor>,
    idle: Arc<IdleTracker>,
    keyring: ReleaseKeyring,
    current_version: String,
    idle_window: Duration,
    idle_poll_interval: Duration,
    update_rx: watch::Receiver<Option<UpdateSpec>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let origin = detect_install_origin(&paths);
    run_update_watcher_with_origin(
        client,
        portal_url,
        paths,
        origin,
        supervisor,
        idle,
        keyring,
        current_version,
        idle_window,
        idle_poll_interval,
        update_rx,
        shutdown_tx,
        shutdown_rx,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn run_update_watcher_with_origin(
    client: Client,
    portal_url: String,
    paths: Paths,
    origin: InstallOrigin,
    supervisor: Arc<Supervisor>,
    idle: Arc<IdleTracker>,
    keyring: ReleaseKeyring,
    current_version: String,
    idle_window: Duration,
    idle_poll_interval: Duration,
    update_rx: watch::Receiver<Option<UpdateSpec>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let current_tesserax_version = resolve_installed_tesserax_version(&paths, None);
    let backend = detect_backend_native().to_string();
    run_update_watcher_full(
        client,
        portal_url,
        paths,
        origin,
        backend,
        current_tesserax_version,
        None,
        supervisor,
        idle,
        keyring,
        current_version,
        idle_window,
        idle_poll_interval,
        update_rx,
        shutdown_tx,
        shutdown_rx,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn run_update_watcher_full(
    client: Client,
    portal_url: String,
    paths: Paths,
    origin: InstallOrigin,
    backend: String,
    current_tesserax_version: String,
    platform_override: Option<String>,
    supervisor: Arc<Supervisor>,
    idle: Arc<IdleTracker>,
    keyring: ReleaseKeyring,
    current_version: String,
    idle_window: Duration,
    idle_poll_interval: Duration,
    mut update_rx: watch::Receiver<Option<UpdateSpec>>,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        if *shutdown_rx.borrow() {
            return;
        }

        let current_spec = update_rx.borrow_and_update().clone();
        let Some(spec) = current_spec else {
            tokio::select! {
                res = update_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                }
            }
            continue;
        };

        let daemon_update_needed = semver_gt(&spec.version, &current_version).unwrap_or(false);
        let tesserax_target = spec
            .tesserax_version
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .filter(|target| semver_gt(target, &current_tesserax_version).unwrap_or(false))
            .map(str::to_string);

        if daemon_update_needed && origin.is_self_managed() {
            if !spec.now
                && !wait_until_idle(
                    &idle,
                    idle_window,
                    idle_poll_interval,
                    &mut update_rx,
                    &mut shutdown_rx,
                )
                .await
            {
                continue;
            }

            let platform = match platform_override.as_deref() {
                Some(p) => p,
                None => match current_platform() {
                    Ok(p) => p,
                    Err(err) => {
                        eprintln!("kindling: self-update skipped: {err}");
                        tokio::select! {
                            _ = update_rx.changed() => {}
                            _ = shutdown_rx.changed() => return,
                        }
                        continue;
                    }
                },
            };

            eprintln!("kindling: applying self-update to version {}", spec.version);
            match download_and_install_update(
                &client,
                &portal_url,
                &paths,
                &spec,
                &keyring,
                &current_version,
                platform,
            )
            .await
            {
                Ok(manifest) => {
                    eprintln!(
                        "kindling: updated current -> versions/{}; stopping instances to restart",
                        manifest.version
                    );
                    supervisor.stop_all().await;
                    let _ = shutdown_tx.send(true);
                    return;
                }
                Err(err) => {
                    eprintln!("kindling: self-update to {} failed: {err}", spec.version);
                    tokio::select! {
                        _ = tokio::time::sleep(RETRY_DELAY_ON_ERROR) => {}
                        _ = update_rx.changed() => {}
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            }
        }

        if daemon_update_needed && !origin.is_self_managed() {
            if let Some(cmd) = origin.upgrade_command() {
                eprintln!(
                    "kindling: skipping binary auto-update to {} (installed via {}; upgrade with: {cmd}); signed component updates remain enabled",
                    spec.version, origin
                );
            } else {
                eprintln!(
                    "kindling: skipping binary auto-update to {} (externally managed); signed component updates remain enabled",
                    spec.version
                );
            }
        }

        if let Some(target_tesserax) = tesserax_target {
            let resolved_platform = match platform_override.as_deref() {
                Some(p) => p,
                None => match current_platform() {
                    Ok(p) => p,
                    Err(err) => {
                        eprintln!("kindling: tesserax auto-update skipped: {err}");
                        tokio::select! {
                            _ = update_rx.changed() => {}
                            _ = shutdown_rx.changed() => return,
                        }
                        continue;
                    }
                },
            };
            let resolved_backend = if is_supported_component_backend(&backend) {
                backend.as_str()
            } else {
                detect_backend_native()
            };
            let component_client =
                components::build_http_client(&portal_url).unwrap_or_else(|_| client.clone());
            eprintln!(
                "kindling: applying tesserax component update {current_tesserax_version} -> {target_tesserax} ({resolved_platform}-{resolved_backend})"
            );
            match components::ensure_with_config(
                &component_client,
                &portal_url,
                &paths,
                COMPONENT_TESSERAX,
                &target_tesserax,
                resolved_backend,
                resolved_platform,
                &keyring,
            )
            .await
            {
                Ok(_) => {
                    if !spec.now
                        && !wait_until_idle(
                            &idle,
                            idle_window,
                            idle_poll_interval,
                            &mut update_rx,
                            &mut shutdown_rx,
                        )
                        .await
                    {
                        continue;
                    }
                    eprintln!(
                        "kindling: updated tesserax -> {target_tesserax}; stopping instances and exiting cleanly for restart"
                    );
                    supervisor.stop_all().await;
                    let _ = shutdown_tx.send(true);
                    return;
                }
                Err(err) => {
                    eprintln!(
                        "kindling: tesserax component update to {target_tesserax} failed: {err}"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(RETRY_DELAY_ON_ERROR) => {}
                        _ = update_rx.changed() => {}
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            }
        }

        tokio::select! {
            res = update_rx.changed() => {
                if res.is_err() {
                    return;
                }
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    return;
                }
            }
        }
    }
}

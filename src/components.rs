use crate::paths::{Paths, write_atomic};
use crate::paths::{bin_name, create_mode, is_executable, swap_dir_link};
use crate::update::{
    ReleaseKeyring, SignatureAlgorithm, current_platform, release_keyring, validate_asset_url,
    verify_manifest_signature, verify_sha256_hex,
};
use anyhow::{Context, anyhow};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use nix::fcntl::{Flock, FlockArg};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Cursor, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use tar::{Archive, Builder, Header};

pub const COMPONENT_TESSERAX: &str = "tesserax";
pub const COMPONENT_MODEL_LOADER: &str = "model-loader";
pub const COMPONENT_MENTAT: &str = "mentat";
pub const COMPONENT_EXLR8ENC: &str = "exlr8enc";
pub const COMPONENT_REALMARK: &str = "realmark";

pub const ALLOWED_COMPONENTS: &[&str] = &[
    COMPONENT_TESSERAX,
    COMPONENT_MODEL_LOADER,
    COMPONENT_MENTAT,
    COMPONENT_EXLR8ENC,
    COMPONENT_REALMARK,
];

const MANIFEST_FILENAME: &str = "manifest.json";
const MANIFEST_SIG_FILENAME: &str = "manifest.json.sig";
const INSTALLED_META_FILENAME: &str = ".installed.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentManifest {
    pub name: String,
    pub version: String,
    pub assets: BTreeMap<String, ComponentAsset>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentAsset {
    pub url: String,
    pub sha256: String,
    pub bin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(default, alias = "bins", skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_sha256s: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssetFormat {
    Raw,
    TarGz,
}

impl ComponentAsset {
    pub fn resolved_format(&self) -> Result<AssetFormat, ComponentError> {
        match self.format.as_deref().map(str::trim) {
            Some("raw") => Ok(AssetFormat::Raw),
            Some("tar.gz") | Some("tgz") => Ok(AssetFormat::TarGz),
            Some(other) => Err(ComponentError::Invalid(format!(
                "unsupported component asset format `{other}`"
            ))),
            None => {
                let path_part = self.url.split('?').next().unwrap_or(&self.url);
                if path_part.ends_with(".tar.gz") || path_part.ends_with(".tgz") {
                    Ok(AssetFormat::TarGz)
                } else {
                    Ok(AssetFormat::Raw)
                }
            }
        }
    }

    pub fn target_files(&self) -> Vec<&str> {
        let mut out = Vec::new();
        if let Some(ref files) = self.files {
            for f in files {
                if !out.contains(&f.as_str()) {
                    out.push(f.as_str());
                }
            }
        }
        if !out.contains(&self.bin.as_str()) {
            out.insert(0, self.bin.as_str());
        }
        out
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentChannelPointer {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct InstalledComponentMeta {
    asset_key: String,
    format: String,
    bin: String,
    files: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ComponentStatus {
    pub name: String,
    pub active_version: Option<String>,
    pub installed_versions: Vec<String>,
    pub active_bin: Option<PathBuf>,
    pub disk_bytes: u64,
    pub signed_manifest_present: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ComponentVerification {
    pub name: String,
    pub version: String,
    pub ok: bool,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrunedVersion {
    pub name: String,
    pub version: String,
    pub freed_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PruneReport {
    pub removed: Vec<PrunedVersion>,
    pub total_freed_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImportedComponent {
    pub name: String,
    pub version: String,
    pub asset_key: String,
    pub bin_path: PathBuf,
}

#[derive(Debug)]
pub enum ComponentError {
    Unsupported(String),
    Invalid(String),
    Other(anyhow::Error),
}

impl ComponentError {
    pub fn is_unsupported(&self) -> bool {
        matches!(self, Self::Unsupported(_))
    }
}

impl fmt::Display for ComponentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported(msg) => write!(f, "unsupported component: {msg}"),
            Self::Invalid(msg) => write!(f, "invalid component: {msg}"),
            Self::Other(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ComponentError {}

pub fn is_allowed_component_name(name: &str) -> bool {
    matches!(
        name,
        COMPONENT_TESSERAX
            | COMPONENT_MODEL_LOADER
            | COMPONENT_MENTAT
            | COMPONENT_EXLR8ENC
            | COMPONENT_REALMARK
    )
}

pub fn is_valid_component_version(version: &str) -> bool {
    if version.is_empty()
        || version.len() > 64
        || version == "."
        || version == ".."
        || version.contains("..")
    {
        return false;
    }
    version
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn is_supported_component_backend(backend: &str) -> bool {
    matches!(
        backend,
        "cuda" | "rocm" | "metal" | "intel" | "host" | "cpu"
    )
}

fn is_safe_bin_name(bin: &str) -> bool {
    !bin.is_empty()
        && bin.len() <= 64
        && bin != "."
        && bin != ".."
        && !bin.contains("..")
        && bin
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn select_asset<'a>(
    manifest: &'a ComponentManifest,
    platform: &str,
    backend: &str,
) -> Option<(&'a str, &'a ComponentAsset)> {
    let specific_key = format!("{platform}-{backend}");
    if let Some((k, v)) = manifest.assets.get_key_value(&specific_key) {
        return Some((k.as_str(), v));
    }
    if let Some((k, v)) = manifest.assets.get_key_value(platform) {
        return Some((k.as_str(), v));
    }
    if let Some((k, v)) = manifest.assets.get_key_value("any") {
        return Some((k.as_str(), v));
    }
    None
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn acquire_component_lock_sync(paths: &Paths, name: &str) -> Result<Flock<File>, ComponentError> {
    let lock_path = paths.component_lock_file(name);
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))
            .map_err(ComponentError::Other)?;
    }
    let mut opts = OpenOptions::new();
    opts.create(true).read(true).write(true).truncate(false);
    create_mode(&mut opts, 0o644);
    let file = opts
        .open(&lock_path)
        .with_context(|| format!("failed to open component lock {}", lock_path.display()))
        .map_err(ComponentError::Other)?;
    Flock::lock(file, FlockArg::LockExclusive).map_err(|(_, errno)| {
        ComponentError::Other(anyhow!(
            "failed to lock component lock {}: {errno}",
            lock_path.display()
        ))
    })
}

async fn acquire_component_lock(paths: &Paths, name: &str) -> Result<Flock<File>, ComponentError> {
    let paths_clone = paths.clone();
    let name_owned = name.to_string();
    tokio::task::spawn_blocking(move || acquire_component_lock_sync(&paths_clone, &name_owned))
        .await
        .map_err(|e| ComponentError::Other(anyhow!("component lock task failed: {e}")))?
}

/// Resolves the latest signed version for component `name` on `channel` (`stable` or `canary`).
pub async fn resolve_channel_version(
    client: &Client,
    portal_url: &str,
    name: &str,
    channel: &str,
    keyring: &ReleaseKeyring,
) -> Result<String, ComponentError> {
    if !is_allowed_component_name(name) {
        return Err(ComponentError::Invalid(format!(
            "unknown component `{name}`"
        )));
    }
    if !matches!(channel, "stable" | "canary") {
        return Err(ComponentError::Invalid(format!(
            "unsupported component channel `{channel}`"
        )));
    }

    let base = portal_url.trim_end_matches('/');
    let ptr_url = format!("{base}/dl/components/{name}/{channel}.json");
    let sig_url = format!("{base}/dl/components/{name}/{channel}.json.sig");

    let ptr_bytes = client
        .get(&ptr_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {ptr_url}"))
        .map_err(ComponentError::Other)?
        .error_for_status()
        .with_context(|| format!("non-success status from {ptr_url}"))
        .map_err(ComponentError::Other)?
        .bytes()
        .await
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;

    let sig_b64 = client
        .get(&sig_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {sig_url}"))
        .map_err(ComponentError::Other)?
        .error_for_status()
        .with_context(|| format!("non-success status from {sig_url}"))
        .map_err(ComponentError::Other)?
        .text()
        .await
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;

    verify_manifest_signature(&ptr_bytes, &sig_b64, keyring)
        .map_err(|e| ComponentError::Invalid(e.to_string()))?;

    let ptr: ComponentChannelPointer = serde_json::from_slice(&ptr_bytes).map_err(|e| {
        ComponentError::Invalid(format!("failed to parse component channel pointer: {e}"))
    })?;
    if ptr.name != name {
        return Err(ComponentError::Invalid(format!(
            "channel pointer name `{}` does not match `{name}`",
            ptr.name
        )));
    }
    if !is_valid_component_version(&ptr.version) {
        return Err(ComponentError::Invalid(format!(
            "invalid component version `{}` in channel pointer",
            ptr.version
        )));
    }
    Ok(ptr.version)
}

/// Resolves the latest signed version for component `name` on `channel`, falling back
/// to `"stable"` if `channel == "canary"` is unavailable.
pub async fn resolve_channel_version_with_fallback(
    client: &Client,
    portal_url: &str,
    name: &str,
    channel: &str,
    keyring: &ReleaseKeyring,
) -> Result<String, ComponentError> {
    match resolve_channel_version(client, portal_url, name, channel, keyring).await {
        Ok(v) => Ok(v),
        Err(_) if channel == "canary" => {
            resolve_channel_version(client, portal_url, name, "stable", keyring).await
        }
        Err(err) => Err(err),
    }
}

/// Resolves the latest signed component version on `channel` (falling back to `"stable"`
/// when `channel == "canary"` is absent), returning `fallback` if offline or unreachable.
pub async fn resolve_component_channel_or_fallback(
    client: &Client,
    portal_url: &str,
    name: &str,
    channel: &str,
    fallback: &str,
    keyring: &ReleaseKeyring,
) -> String {
    match resolve_channel_version_with_fallback(client, portal_url, name, channel, keyring).await {
        Ok(ver) => ver,
        Err(_) => fallback.to_string(),
    }
}

/// Ensures signed component `name` at `version` for `backend` is present under
/// `<state>/components/<name>/<version>/<bin>` (mode 0755) and returns its path.
pub async fn ensure(
    portal_url: &str,
    paths: &Paths,
    name: &str,
    version: &str,
    backend: &str,
) -> Result<PathBuf, ComponentError> {
    let platform = current_platform().map_err(|e| ComponentError::Unsupported(e.to_string()))?;
    let client = build_http_client(portal_url)?;
    ensure_with_config(
        &client,
        portal_url,
        paths,
        name,
        version,
        backend,
        platform,
        release_keyring(),
    )
    .await
}

pub fn build_http_client(portal_url: &str) -> Result<Client, ComponentError> {
    let mut builder = Client::builder().timeout(Duration::from_secs(180));
    if portal_url.starts_with("http://127.0.0.1") || portal_url.starts_with("http://localhost") {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|e| ComponentError::Other(anyhow!(e)))
}

#[allow(clippy::too_many_arguments)]
pub async fn ensure_with_config(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    name: &str,
    version: &str,
    backend: &str,
    platform: &str,
    keyring: &ReleaseKeyring,
) -> Result<PathBuf, ComponentError> {
    if !is_allowed_component_name(name) {
        return Err(ComponentError::Invalid(format!(
            "unknown component `{name}`"
        )));
    }
    if !is_valid_component_version(version) {
        return Err(ComponentError::Invalid(format!(
            "invalid component version `{version}`"
        )));
    }
    if !is_supported_component_backend(backend) {
        return Err(ComponentError::Unsupported(format!(
            "unsupported backend `{backend}` for component `{name}`"
        )));
    }

    let resolved_version_owned: String;
    let version = if let Some(channel) = match version {
        "latest" | "stable" => Some("stable"),
        "canary" => Some("canary"),
        _ => None,
    } {
        match resolve_channel_version(client, portal_url, name, channel, keyring).await {
            Ok(v) => {
                resolved_version_owned = v;
                resolved_version_owned.as_str()
            }
            Err(ComponentError::Other(err)) => {
                if let Some(cached) = latest_installed_component_bin(paths, name) {
                    return Ok(cached);
                }
                return Err(ComponentError::Other(err));
            }
            Err(err) => return Err(err),
        }
    } else {
        version
    };

    let _lock = acquire_component_lock(paths, name).await?;

    let version_dir = paths.component_version_dir(name, version);
    if let Some(cached) = find_cached_component_bin(&version_dir, name) {
        let _ = repoint_component_current(paths, name, version);
        return Ok(cached);
    }

    let base = portal_url.trim_end_matches('/');
    let manifest_url = format!("{base}/dl/components/{name}/{version}/manifest.json");
    let sig_url = format!("{base}/dl/components/{name}/{version}/manifest.json.sig");

    let manifest_bytes = client
        .get(&manifest_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {manifest_url}"))
        .map_err(ComponentError::Other)?
        .error_for_status()
        .with_context(|| format!("non-success status from {manifest_url}"))
        .map_err(ComponentError::Other)?
        .bytes()
        .await
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;

    let sig_b64 = client
        .get(&sig_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {sig_url}"))
        .map_err(ComponentError::Other)?
        .error_for_status()
        .with_context(|| format!("non-success status from {sig_url}"))
        .map_err(ComponentError::Other)?
        .text()
        .await
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;

    let (manifest, _) =
        parse_and_verify_component_manifest(&manifest_bytes, &sig_b64, keyring, name, version)?;

    let Some((asset_key, asset)) = select_asset(&manifest, platform, backend) else {
        return Err(ComponentError::Unsupported(format!(
            "component `{name}` {version} has no asset for `{platform}-{backend}`, `{platform}`, or `any`"
        )));
    };
    let asset_key = asset_key.to_string();
    let asset = asset.clone();

    validate_asset_filenames(&asset)?;

    let dest_path = version_dir.join(&asset.bin);
    if all_target_files_exist(&version_dir, &asset) {
        let _ = repoint_component_current(paths, name, version);
        return Ok(dest_path);
    }

    validate_asset_url(&asset.url).map_err(|e| ComponentError::Invalid(e.to_string()))?;

    let asset_bytes = client
        .get(&asset.url)
        .send()
        .await
        .with_context(|| format!("failed to fetch component asset {}", asset.url))
        .map_err(ComponentError::Other)?
        .error_for_status()
        .with_context(|| format!("non-success status from {}", asset.url))
        .map_err(ComponentError::Other)?
        .bytes()
        .await
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;

    install_verified_asset(
        paths,
        name,
        version,
        &manifest_bytes,
        &sig_b64,
        &asset_key,
        &asset,
        &asset_bytes,
    )?;

    prune_other_versions(&paths.component_dir(name), version);
    Ok(dest_path)
}

pub(crate) fn find_cached_component_bin(version_dir: &Path, name: &str) -> Option<PathBuf> {
    match fs::read(version_dir.join(INSTALLED_META_FILENAME)) {
        Ok(raw) => {
            let meta: InstalledComponentMeta = serde_json::from_slice(&raw).ok()?;
            let primary = version_dir.join(&meta.bin);
            let complete = is_safe_bin_name(&meta.bin)
                && primary.is_file()
                && meta
                    .files
                    .keys()
                    .all(|f| is_safe_bin_name(f) && version_dir.join(f).is_file());
            return complete.then_some(primary);
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return None,
    }

    let default_cached = version_dir.join(bin_name(name));
    if default_cached.is_file() {
        return Some(default_cached);
    }
    if name == COMPONENT_REALMARK {
        let ripal_cached = version_dir.join("ripal.py");
        if ripal_cached.is_file() {
            return Some(ripal_cached);
        }
    }
    None
}

fn all_target_files_exist(version_dir: &Path, asset: &ComponentAsset) -> bool {
    asset
        .target_files()
        .iter()
        .all(|f| version_dir.join(f).is_file())
}

fn parse_and_verify_component_manifest(
    manifest_bytes: &[u8],
    sig_b64: &str,
    keyring: &ReleaseKeyring,
    expected_name: &str,
    expected_version: &str,
) -> Result<(ComponentManifest, SignatureAlgorithm), ComponentError> {
    let alg = verify_manifest_signature(manifest_bytes, sig_b64, keyring)
        .map_err(|e| ComponentError::Invalid(e.to_string()))?;

    let manifest: ComponentManifest = serde_json::from_slice(manifest_bytes)
        .map_err(|e| ComponentError::Invalid(format!("failed to parse component manifest: {e}")))?;

    if manifest.name != expected_name {
        return Err(ComponentError::Invalid(format!(
            "manifest name `{}` does not match requested `{expected_name}`",
            manifest.name
        )));
    }
    if manifest.version != expected_version {
        return Err(ComponentError::Invalid(format!(
            "manifest version `{}` does not match requested `{expected_version}`",
            manifest.version
        )));
    }
    Ok((manifest, alg))
}

fn validate_asset_filenames(asset: &ComponentAsset) -> Result<(), ComponentError> {
    for bin in asset.target_files() {
        if !is_safe_bin_name(bin) {
            return Err(ComponentError::Invalid(format!(
                "unsafe binary name `{bin}` in component manifest"
            )));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn install_verified_asset(
    paths: &Paths,
    name: &str,
    version: &str,
    manifest_bytes: &[u8],
    sig_b64: &str,
    asset_key: &str,
    asset: &ComponentAsset,
    asset_bytes: &[u8],
) -> Result<PathBuf, ComponentError> {
    validate_asset_filenames(asset)?;
    let format = asset.resolved_format()?;
    verify_sha256_hex(asset_bytes, &asset.sha256)
        .map_err(|e| ComponentError::Invalid(e.to_string()))?;

    let version_dir = paths.component_version_dir(name, version);
    let installed_hashes = match format {
        AssetFormat::Raw => {
            let dest_path = version_dir.join(&asset.bin);
            write_executable_atomic(&dest_path, asset_bytes).map_err(ComponentError::Other)?;
            let mut map = BTreeMap::new();
            map.insert(asset.bin.clone(), sha256_hex(asset_bytes));
            map
        }
        AssetFormat::TarGz => {
            let expected = asset.target_files();
            extract_tarball_binaries(asset_bytes, &version_dir, &expected)?
        }
    };

    if let Some(ref signed_file_hashes) = asset.file_sha256s {
        for (fname, expected_sha) in signed_file_hashes {
            let Some(actual_sha) = installed_hashes.get(fname) else {
                let _ = fs::remove_dir_all(&version_dir);
                return Err(ComponentError::Invalid(format!(
                    "expected extracted file `{fname}` missing from installed hashes"
                )));
            };
            if !actual_sha.eq_ignore_ascii_case(expected_sha.trim()) {
                let _ = fs::remove_dir_all(&version_dir);
                return Err(ComponentError::Invalid(format!(
                    "extracted file `{fname}` sha256 mismatch"
                )));
            }
        }
    }

    write_atomic(&version_dir.join(MANIFEST_FILENAME), manifest_bytes, false)
        .map_err(ComponentError::Other)?;
    let normalized_sig = format!("{}\n", sig_b64.trim());
    write_atomic(
        &version_dir.join(MANIFEST_SIG_FILENAME),
        normalized_sig.as_bytes(),
        false,
    )
    .map_err(ComponentError::Other)?;

    let meta = InstalledComponentMeta {
        asset_key: asset_key.to_string(),
        format: match format {
            AssetFormat::Raw => "raw".to_string(),
            AssetFormat::TarGz => "tar.gz".to_string(),
        },
        bin: asset.bin.clone(),
        files: installed_hashes,
    };
    let meta_bytes =
        serde_json::to_vec_pretty(&meta).map_err(|e| ComponentError::Other(anyhow!(e)))?;
    write_atomic(
        &version_dir.join(INSTALLED_META_FILENAME),
        &meta_bytes,
        false,
    )
    .map_err(ComponentError::Other)?;

    repoint_component_current(paths, name, version).map_err(ComponentError::Other)?;
    Ok(version_dir.join(&asset.bin))
}

fn validate_tar_entry_path(raw_path: &Path) -> Result<Vec<String>, ComponentError> {
    let raw_str = raw_path.to_str().ok_or_else(|| {
        ComponentError::Invalid("non-UTF-8 path in component archive".to_string())
    })?;
    if raw_str.contains('\0') || raw_str.contains('\\') {
        return Err(ComponentError::Invalid(format!(
            "unsafe path `{raw_str}` in component archive"
        )));
    }
    let mut normals = Vec::new();
    for comp in raw_path.components() {
        match comp {
            Component::CurDir => continue,
            Component::Normal(os) => {
                let s = os.to_str().ok_or_else(|| {
                    ComponentError::Invalid("non-UTF-8 component in archive path".to_string())
                })?;
                if s.is_empty() || s == "." || s == ".." {
                    return Err(ComponentError::Invalid(format!(
                        "unsafe path segment `{s}` in component archive"
                    )));
                }
                normals.push(s.to_string());
            }
            Component::RootDir | Component::Prefix(_) | Component::ParentDir => {
                return Err(ComponentError::Invalid(format!(
                    "path traversal rejected in component archive: `{raw_str}`"
                )));
            }
        }
    }
    Ok(normals)
}

/// Extracts `expected_files` from a `.tar.gz` archive into `version_dir` with mode `0755`,
/// rejecting path traversal, symlinks/hardlinks, duplicate targets, and missing expected files.
pub fn extract_tarball_binaries(
    tarball_bytes: &[u8],
    version_dir: &Path,
    expected_files: &[&str],
) -> Result<BTreeMap<String, String>, ComponentError> {
    let expected_set: BTreeSet<&str> = expected_files.iter().copied().collect();
    for f in &expected_set {
        if !is_safe_bin_name(f) {
            return Err(ComponentError::Invalid(format!(
                "unsafe expected binary name `{f}`"
            )));
        }
    }

    let gz = GzDecoder::new(Cursor::new(tarball_bytes));
    let mut archive = Archive::new(gz);
    let entries = archive.entries().map_err(|e| {
        ComponentError::Invalid(format!("failed to read component tar archive: {e}"))
    })?;

    let mut extracted_payloads: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    for entry_res in entries {
        let mut entry = entry_res.map_err(|e| {
            ComponentError::Invalid(format!("corrupt tar entry in component archive: {e}"))
        })?;
        let rel_path = entry
            .path()
            .map_err(|e| ComponentError::Invalid(format!("invalid tar entry path: {e}")))?
            .into_owned();
        let segments = validate_tar_entry_path(&rel_path)?;

        let entry_type = entry.header().entry_type();
        if entry_type.is_dir() {
            continue;
        }
        if !entry_type.is_file() {
            return Err(ComponentError::Invalid(format!(
                "unexpected non-file entry `{}` in component archive",
                rel_path.display()
            )));
        }

        let Some(basename) = segments.last() else {
            return Err(ComponentError::Invalid(
                "empty file path in component archive".to_string(),
            ));
        };
        if !expected_set.contains(basename.as_str()) {
            continue;
        }
        if extracted_payloads.contains_key(basename) {
            return Err(ComponentError::Invalid(format!(
                "duplicate target binary `{basename}` in component archive"
            )));
        }

        let mut buf = Vec::new();
        entry.read_to_end(&mut buf).map_err(|e| {
            ComponentError::Invalid(format!("failed reading `{basename}` from archive: {e}"))
        })?;
        extracted_payloads.insert(basename.clone(), buf);
    }

    for required in &expected_set {
        if !extracted_payloads.contains_key(*required) {
            return Err(ComponentError::Invalid(format!(
                "component archive missing expected binary `{required}`"
            )));
        }
    }

    let mut hashes = BTreeMap::new();
    let mut written_paths = Vec::new();
    for (fname, data) in &extracted_payloads {
        let dest = version_dir.join(fname);
        if let Err(err) = write_executable_atomic(&dest, data) {
            for p in written_paths {
                let _ = fs::remove_file(p);
            }
            return Err(ComponentError::Other(err));
        }
        written_paths.push(dest);
        hashes.insert(fname.clone(), sha256_hex(data));
    }

    Ok(hashes)
}

pub fn repoint_component_current(paths: &Paths, name: &str, version: &str) -> anyhow::Result<()> {
    if !is_allowed_component_name(name) {
        anyhow::bail!("unknown component `{name}`");
    }
    if !is_valid_component_version(version) {
        anyhow::bail!("invalid component version `{version}`");
    }

    let comp_dir = paths.component_dir(name);
    fs::create_dir_all(&comp_dir)?;
    let current_link = paths.component_current_link(name);
    swap_dir_link(&current_link, Path::new(version))
        .with_context(|| format!("failed to repoint {} -> {version}", current_link.display()))
}

pub fn read_component_current_version(paths: &Paths, name: &str) -> Option<String> {
    let target = fs::read_link(paths.component_current_link(name)).ok()?;
    let ver = target.file_name()?.to_str()?.to_string();
    if is_valid_component_version(&ver) && paths.component_version_dir(name, &ver).is_dir() {
        Some(ver)
    } else {
        None
    }
}

pub fn list_installed_versions(paths: &Paths, name: &str) -> Vec<String> {
    let comp_dir = paths.component_dir(name);
    let Ok(entries) = fs::read_dir(&comp_dir) else {
        return Vec::new();
    };
    let mut versions = Vec::new();
    for entry in entries.flatten() {
        let Some(fname) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if fname == "current" || fname.starts_with('.') || !is_valid_component_version(&fname) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            versions.push(fname);
        }
    }
    versions.sort_by(|a, b| compare_versions_desc(a, b));
    versions
}

fn compare_versions_desc(a: &str, b: &str) -> std::cmp::Ordering {
    let pa = semver::Version::parse(a.trim_start_matches('v')).ok();
    let pb = semver::Version::parse(b.trim_start_matches('v')).ok();
    match (pa, pb) {
        (Some(va), Some(vb)) => vb.cmp(&va).then_with(|| b.cmp(a)),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => b.cmp(a),
    }
}

pub fn latest_installed_component_bin(paths: &Paths, name: &str) -> Option<PathBuf> {
    if let Some(cur_ver) = read_component_current_version(paths, name) {
        let cur_dir = paths.component_version_dir(name, &cur_ver);
        if let Some(bin) = find_cached_component_bin(&cur_dir, name) {
            return Some(bin);
        }
    }
    for ver in list_installed_versions(paths, name) {
        let vdir = paths.component_version_dir(name, &ver);
        if let Some(bin) = find_cached_component_bin(&vdir, name) {
            return Some(bin);
        }
    }
    None
}

fn dir_size_bytes(path: &Path) -> u64 {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return 0;
    };
    if meta.file_type().is_symlink() {
        return 0;
    }
    if meta.is_file() {
        return meta.len();
    }
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| dir_size_bytes(&entry.path()))
        .sum()
}

pub fn components_status(paths: &Paths) -> Vec<ComponentStatus> {
    ALLOWED_COMPONENTS
        .iter()
        .map(|&name| {
            let installed_versions = list_installed_versions(paths, name);
            let active_version = read_component_current_version(paths, name)
                .or_else(|| installed_versions.first().cloned());
            let active_bin = active_version.as_deref().and_then(|v| {
                find_cached_component_bin(&paths.component_version_dir(name, v), name)
            });
            let signed_manifest_present = active_version.as_deref().is_some_and(|v| {
                let vdir = paths.component_version_dir(name, v);
                vdir.join(MANIFEST_FILENAME).is_file() && vdir.join(MANIFEST_SIG_FILENAME).is_file()
            });
            let disk_bytes = installed_versions
                .iter()
                .map(|v| dir_size_bytes(&paths.component_version_dir(name, v)))
                .sum();
            ComponentStatus {
                name: name.to_string(),
                active_version,
                installed_versions,
                active_bin,
                disk_bytes,
                signed_manifest_present,
            }
        })
        .collect()
}

pub fn prune_components(paths: &Paths, keep: usize) -> Result<PruneReport, ComponentError> {
    let keep = keep.max(1);
    let mut report = PruneReport::default();

    for &name in ALLOWED_COMPONENTS {
        let comp_dir = paths.component_dir(name);
        if !comp_dir.is_dir() {
            continue;
        }
        let _lock = acquire_component_lock_sync(paths, name)?;
        let versions = list_installed_versions(paths, name);
        if versions.len() <= keep {
            continue;
        }
        let active = read_component_current_version(paths, name);
        let mut to_keep: BTreeSet<String> = BTreeSet::new();
        if let Some(ref cur) = active {
            to_keep.insert(cur.clone());
        }
        for ver in &versions {
            if to_keep.len() >= keep {
                break;
            }
            to_keep.insert(ver.clone());
        }

        for ver in versions {
            if to_keep.contains(&ver) {
                continue;
            }
            let vdir = paths.component_version_dir(name, &ver);
            let freed = dir_size_bytes(&vdir);
            if fs::remove_dir_all(&vdir).is_ok() {
                report.total_freed_bytes = report.total_freed_bytes.saturating_add(freed);
                report.removed.push(PrunedVersion {
                    name: name.to_string(),
                    version: ver,
                    freed_bytes: freed,
                });
            }
        }
    }

    Ok(report)
}

pub fn verify_components(paths: &Paths, keyring: &ReleaseKeyring) -> Vec<ComponentVerification> {
    let mut results = Vec::new();
    for &name in ALLOWED_COMPONENTS {
        for version in list_installed_versions(paths, name) {
            let vdir = paths.component_version_dir(name, &version);
            let res = verify_installed_version(&vdir, name, &version, keyring);
            match res {
                Ok(msg) => results.push(ComponentVerification {
                    name: name.to_string(),
                    version,
                    ok: true,
                    message: msg,
                }),
                Err(err) => results.push(ComponentVerification {
                    name: name.to_string(),
                    version,
                    ok: false,
                    message: err.to_string(),
                }),
            }
        }
    }
    results
}

fn verify_installed_version(
    version_dir: &Path,
    name: &str,
    version: &str,
    keyring: &ReleaseKeyring,
) -> Result<String, ComponentError> {
    let manifest_path = version_dir.join(MANIFEST_FILENAME);
    let sig_path = version_dir.join(MANIFEST_SIG_FILENAME);

    let manifest_bytes = fs::read(&manifest_path).map_err(|e| {
        ComponentError::Invalid(format!("missing {}: {e}", manifest_path.display()))
    })?;
    let sig_b64 = fs::read_to_string(&sig_path)
        .map_err(|e| ComponentError::Invalid(format!("missing {}: {e}", sig_path.display())))?;

    let (manifest, alg) =
        parse_and_verify_component_manifest(&manifest_bytes, &sig_b64, keyring, name, version)?;

    let installed_meta: Option<InstalledComponentMeta> =
        fs::read_to_string(version_dir.join(INSTALLED_META_FILENAME))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok());

    let asset = if let Some(ref meta) = installed_meta {
        manifest.assets.get(&meta.asset_key)
    } else if let Ok(platform) = current_platform() {
        let backend = crate::machine::detect_backend_native();
        select_asset(&manifest, platform, backend).map(|(_, a)| a)
    } else {
        manifest.assets.values().next()
    };

    let Some(asset) = asset else {
        return Err(ComponentError::Invalid(
            "installed asset key not found in signed manifest".to_string(),
        ));
    };

    let format = asset.resolved_format()?;
    match format {
        AssetFormat::Raw => {
            let bin_path = version_dir.join(&asset.bin);
            let data = fs::read(&bin_path).map_err(|e| {
                ComponentError::Invalid(format!("missing binary {}: {e}", bin_path.display()))
            })?;
            verify_sha256_hex(&data, &asset.sha256)
                .map_err(|e| ComponentError::Invalid(e.to_string()))?;
            check_executable_mode(&bin_path)?;
            Ok(format!(
                "verified {} ({} + sha256)",
                asset.bin,
                alg.as_str()
            ))
        }
        AssetFormat::TarGz => {
            let target_files = asset.target_files();
            for fname in &target_files {
                let bin_path = version_dir.join(fname);
                let data = fs::read(&bin_path).map_err(|e| {
                    ComponentError::Invalid(format!("missing binary {}: {e}", bin_path.display()))
                })?;
                check_executable_mode(&bin_path)?;
                if let Some(ref signed_hashes) = asset.file_sha256s {
                    let expected = signed_hashes.get(*fname).ok_or_else(|| {
                        ComponentError::Invalid(format!(
                            "missing signed file_sha256s entry for `{fname}`"
                        ))
                    })?;
                    verify_sha256_hex(&data, expected)
                        .map_err(|e| ComponentError::Invalid(format!("{fname}: {e}")))?;
                } else if let Some(ref meta) = installed_meta
                    && let Some(expected) = meta.files.get(*fname)
                {
                    verify_sha256_hex(&data, expected)
                        .map_err(|e| ComponentError::Invalid(format!("{fname}: {e}")))?;
                }
            }
            Ok(format!(
                "verified {} file(s) ({} + sha256)",
                target_files.len(),
                alg.as_str()
            ))
        }
    }
}

fn check_executable_mode(path: &Path) -> Result<(), ComponentError> {
    fs::metadata(path)
        .map_err(|e| ComponentError::Invalid(format!("stat {}: {e}", path.display())))?;
    if !is_executable(path) {
        return Err(ComponentError::Invalid(format!(
            "binary {} is not executable",
            path.display()
        )));
    }
    Ok(())
}

/// Exports verified component bundles directly from `portal_url` into a portable `.tar.gz`
/// archive for offline/airgapped hosts. Each entry is Ed25519- and SHA-256-verified before
/// being written into the archive.
#[allow(clippy::too_many_arguments)]
pub async fn export_components_from_portal(
    client: &Client,
    portal_url: &str,
    specs: &[(String, String)],
    platform: &str,
    backend: &str,
    out_path: &Path,
    keyring: &ReleaseKeyring,
) -> Result<usize, ComponentError> {
    if specs.is_empty() {
        return Err(ComponentError::Invalid(
            "at least one component must be specified for export".to_string(),
        ));
    }
    if !is_supported_component_backend(backend) {
        return Err(ComponentError::Unsupported(format!(
            "unsupported backend `{backend}`"
        )));
    }

    let mut items: Vec<ExportBundleEntry> = Vec::new();
    let base = portal_url.trim_end_matches('/');

    for (name, version) in specs {
        if !is_allowed_component_name(name) {
            return Err(ComponentError::Invalid(format!(
                "unknown component `{name}`"
            )));
        }
        if !is_valid_component_version(version) {
            return Err(ComponentError::Invalid(format!(
                "invalid component version `{version}`"
            )));
        }

        let manifest_url = format!("{base}/dl/components/{name}/{version}/manifest.json");
        let sig_url = format!("{base}/dl/components/{name}/{version}/manifest.json.sig");

        let manifest_bytes = client
            .get(&manifest_url)
            .send()
            .await
            .with_context(|| format!("failed to fetch {manifest_url}"))
            .map_err(ComponentError::Other)?
            .error_for_status()
            .with_context(|| format!("non-success status from {manifest_url}"))
            .map_err(ComponentError::Other)?
            .bytes()
            .await
            .map_err(|e| ComponentError::Other(anyhow!(e)))?
            .to_vec();

        let sig_b64 = client
            .get(&sig_url)
            .send()
            .await
            .with_context(|| format!("failed to fetch {sig_url}"))
            .map_err(ComponentError::Other)?
            .error_for_status()
            .with_context(|| format!("non-success status from {sig_url}"))
            .map_err(ComponentError::Other)?
            .text()
            .await
            .map_err(|e| ComponentError::Other(anyhow!(e)))?;

        let (manifest, _) =
            parse_and_verify_component_manifest(&manifest_bytes, &sig_b64, keyring, name, version)?;
        let Some((asset_key, asset)) = select_asset(&manifest, platform, backend) else {
            return Err(ComponentError::Unsupported(format!(
                "component `{name}` {version} has no asset for `{platform}-{backend}`, `{platform}`, or `any`"
            )));
        };
        validate_asset_filenames(asset)?;
        validate_asset_url(&asset.url).map_err(|e| ComponentError::Invalid(e.to_string()))?;

        let asset_bytes = client
            .get(&asset.url)
            .send()
            .await
            .with_context(|| format!("failed to fetch component asset {}", asset.url))
            .map_err(ComponentError::Other)?
            .error_for_status()
            .with_context(|| format!("non-success status from {}", asset.url))
            .map_err(ComponentError::Other)?
            .bytes()
            .await
            .map_err(|e| ComponentError::Other(anyhow!(e)))?
            .to_vec();

        verify_sha256_hex(&asset_bytes, &asset.sha256)
            .map_err(|e| ComponentError::Invalid(e.to_string()))?;

        items.push(ExportBundleEntry {
            name: name.clone(),
            version: version.clone(),
            manifest_bytes,
            sig_bytes: format!("{}\n", sig_b64.trim()).into_bytes(),
            asset_key: asset_key.to_string(),
            asset_bytes,
        });
    }

    write_export_bundle(out_path, &items)?;
    Ok(items.len())
}

/// Exports verified locally-installed raw components from `<state>/components/` into a portable
/// `.tar.gz` archive. Every manifest signature and asset SHA-256 is verified before bundling.
pub fn export_components_from_cache(
    paths: &Paths,
    names: &[String],
    out_path: &Path,
    keyring: &ReleaseKeyring,
) -> Result<usize, ComponentError> {
    let targets: Vec<String> = if names.is_empty() {
        ALLOWED_COMPONENTS
            .iter()
            .filter(|&&n| !list_installed_versions(paths, n).is_empty())
            .map(|&n| n.to_string())
            .collect()
    } else {
        names.to_vec()
    };

    if targets.is_empty() {
        return Err(ComponentError::Invalid(
            "no installed components found to export".to_string(),
        ));
    }

    let mut items = Vec::new();
    for name in &targets {
        if !is_allowed_component_name(name) {
            return Err(ComponentError::Invalid(format!(
                "unknown component `{name}`"
            )));
        }
        let version = read_component_current_version(paths, name)
            .or_else(|| list_installed_versions(paths, name).into_iter().next())
            .ok_or_else(|| {
                ComponentError::Invalid(format!("component `{name}` is not installed"))
            })?;
        let vdir = paths.component_version_dir(name, &version);
        let manifest_bytes = fs::read(vdir.join(MANIFEST_FILENAME)).map_err(|e| {
            ComponentError::Invalid(format!(
                "component `{name}` {version} is missing signed manifest.json: {e}"
            ))
        })?;
        let sig_b64 = fs::read_to_string(vdir.join(MANIFEST_SIG_FILENAME)).map_err(|e| {
            ComponentError::Invalid(format!(
                "component `{name}` {version} is missing manifest.json.sig: {e}"
            ))
        })?;
        let (manifest, _) = parse_and_verify_component_manifest(
            &manifest_bytes,
            &sig_b64,
            keyring,
            name,
            &version,
        )?;
        let meta: InstalledComponentMeta = serde_json::from_str(
            &fs::read_to_string(vdir.join(INSTALLED_META_FILENAME)).map_err(|e| {
                ComponentError::Invalid(format!(
                    "component `{name}` {version} is missing installation metadata: {e}"
                ))
            })?,
        )
        .map_err(|e| ComponentError::Invalid(format!("invalid installation metadata: {e}")))?;

        let Some(asset) = manifest.assets.get(&meta.asset_key) else {
            return Err(ComponentError::Invalid(format!(
                "asset key `{}` missing in signed manifest for `{name}` {version}",
                meta.asset_key
            )));
        };
        if asset.resolved_format()? != AssetFormat::Raw {
            return Err(ComponentError::Invalid(format!(
                "component `{name}` {version} was installed from an archive; export with --online from portal to include the original signed archive"
            )));
        }
        let bin_bytes = fs::read(vdir.join(&asset.bin)).map_err(|e| {
            ComponentError::Invalid(format!(
                "missing binary `{}` for `{name}` {version}: {e}",
                asset.bin
            ))
        })?;
        verify_sha256_hex(&bin_bytes, &asset.sha256)
            .map_err(|e| ComponentError::Invalid(e.to_string()))?;

        items.push(ExportBundleEntry {
            name: name.clone(),
            version,
            manifest_bytes,
            sig_bytes: format!("{}\n", sig_b64.trim()).into_bytes(),
            asset_key: meta.asset_key,
            asset_bytes: bin_bytes,
        });
    }

    write_export_bundle(out_path, &items)?;
    Ok(items.len())
}

struct ExportBundleEntry {
    name: String,
    version: String,
    manifest_bytes: Vec<u8>,
    sig_bytes: Vec<u8>,
    asset_key: String,
    asset_bytes: Vec<u8>,
}

fn write_export_bundle(out_path: &Path, items: &[ExportBundleEntry]) -> Result<(), ComponentError> {
    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))
            .map_err(ComponentError::Other)?;
    }
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut tar = Builder::new(&mut enc);
        for item in items {
            let prefix = format!("{}/{}", item.name, item.version);
            append_tar_bytes(
                &mut tar,
                &format!("{prefix}/{MANIFEST_FILENAME}"),
                &item.manifest_bytes,
                0o644,
            )?;
            append_tar_bytes(
                &mut tar,
                &format!("{prefix}/{MANIFEST_SIG_FILENAME}"),
                &item.sig_bytes,
                0o644,
            )?;
            append_tar_bytes(
                &mut tar,
                &format!("{prefix}/assets/{}", item.asset_key),
                &item.asset_bytes,
                0o644,
            )?;
        }
        tar.finish().map_err(|e| {
            ComponentError::Other(anyhow!("failed to finalize export archive: {e}"))
        })?;
    }
    let finished = enc
        .finish()
        .map_err(|e| ComponentError::Other(anyhow!("failed to compress export archive: {e}")))?;
    write_atomic(out_path, &finished, false).map_err(ComponentError::Other)?;
    Ok(())
}

fn append_tar_bytes<W: Write>(
    tar: &mut Builder<W>,
    path: &str,
    data: &[u8],
    mode: u32,
) -> Result<(), ComponentError> {
    let mut header = Header::new_gnu();
    header.set_size(data.len() as u64);
    header.set_mode(mode);
    header.set_cksum();
    tar.append_data(&mut header, path, data)
        .map_err(|e| ComponentError::Other(anyhow!("failed adding `{path}` to bundle: {e}")))
}

#[derive(Default)]
struct BundleComponentParts {
    manifest: Option<Vec<u8>>,
    sig: Option<String>,
    assets: BTreeMap<String, Vec<u8>>,
}

/// Imports an offline/airgap component bundle `.tar.gz`, re-verifying every Ed25519 manifest
/// signature against `pubkey_bytes` and every asset SHA-256 before writing into `<state>/components/`.
pub fn import_components(
    bundle_path: &Path,
    paths: &Paths,
    keyring: &ReleaseKeyring,
) -> Result<Vec<ImportedComponent>, ComponentError> {
    let bundle_bytes = fs::read(bundle_path)
        .with_context(|| format!("failed to read component bundle {}", bundle_path.display()))
        .map_err(ComponentError::Other)?;
    import_components_from_bytes(&bundle_bytes, paths, keyring)
}

pub fn import_components_from_bytes(
    bundle_bytes: &[u8],
    paths: &Paths,
    keyring: &ReleaseKeyring,
) -> Result<Vec<ImportedComponent>, ComponentError> {
    let gz = GzDecoder::new(Cursor::new(bundle_bytes));
    let mut archive = Archive::new(gz);
    let entries = archive
        .entries()
        .map_err(|e| ComponentError::Invalid(format!("failed to read component bundle: {e}")))?;

    let mut grouped: BTreeMap<(String, String), BundleComponentParts> = BTreeMap::new();

    for entry_res in entries {
        let mut entry =
            entry_res.map_err(|e| ComponentError::Invalid(format!("corrupt bundle entry: {e}")))?;
        let rel_path = entry
            .path()
            .map_err(|e| ComponentError::Invalid(format!("invalid bundle entry path: {e}")))?
            .into_owned();
        let segments = validate_tar_entry_path(&rel_path)?;
        let entry_type = entry.header().entry_type();
        if entry_type.is_dir() {
            continue;
        }
        if !entry_type.is_file() {
            return Err(ComponentError::Invalid(format!(
                "unexpected non-file entry `{}` in component bundle",
                rel_path.display()
            )));
        }

        if segments.len() < 3 {
            return Err(ComponentError::Invalid(format!(
                "unexpected entry path `{}` in component bundle",
                rel_path.display()
            )));
        }
        let name = &segments[0];
        let version = &segments[1];
        if !is_allowed_component_name(name) {
            return Err(ComponentError::Invalid(format!(
                "disallowed component `{name}` in bundle"
            )));
        }
        if !is_valid_component_version(version) {
            return Err(ComponentError::Invalid(format!(
                "invalid component version `{version}` in bundle"
            )));
        }

        let mut data = Vec::new();
        entry
            .read_to_end(&mut data)
            .map_err(|e| ComponentError::Invalid(format!("failed reading bundle entry: {e}")))?;

        let parts = grouped.entry((name.clone(), version.clone())).or_default();
        match (segments.len(), segments[2].as_str()) {
            (3, MANIFEST_FILENAME) => parts.manifest = Some(data),
            (3, MANIFEST_SIG_FILENAME) => {
                let s = String::from_utf8(data).map_err(|_| {
                    ComponentError::Invalid("manifest.json.sig is not valid UTF-8".to_string())
                })?;
                parts.sig = Some(s);
            }
            (4, "assets") => {
                let asset_key = &segments[3];
                if !is_safe_bin_name(asset_key) {
                    return Err(ComponentError::Invalid(format!(
                        "unsafe asset key `{asset_key}` in bundle"
                    )));
                }
                parts.assets.insert(asset_key.clone(), data);
            }
            _ => {
                return Err(ComponentError::Invalid(format!(
                    "unexpected file `{}` in component bundle",
                    rel_path.display()
                )));
            }
        }
    }

    if grouped.is_empty() {
        return Err(ComponentError::Invalid(
            "component bundle contains no components".to_string(),
        ));
    }

    // Verify ALL signatures and SHA-256 digests before mutating disk!
    struct VerifiedImport<'a> {
        name: String,
        version: String,
        manifest_bytes: &'a [u8],
        sig_b64: &'a str,
        asset_key: String,
        asset: ComponentAsset,
        asset_bytes: &'a [u8],
    }
    let mut verified: Vec<VerifiedImport<'_>> = Vec::new();

    for ((name, version), parts) in &grouped {
        let manifest_bytes = parts.manifest.as_deref().ok_or_else(|| {
            ComponentError::Invalid(format!(
                "bundle missing manifest.json for `{name}` {version}"
            ))
        })?;
        let sig_b64 = parts.sig.as_deref().ok_or_else(|| {
            ComponentError::Invalid(format!(
                "bundle missing manifest.json.sig for `{name}` {version}"
            ))
        })?;
        let (manifest, _) =
            parse_and_verify_component_manifest(manifest_bytes, sig_b64, keyring, name, version)?;
        if parts.assets.is_empty() {
            return Err(ComponentError::Invalid(format!(
                "bundle has no asset payload for `{name}` {version}"
            )));
        }

        for (asset_key, asset_bytes) in &parts.assets {
            let asset = manifest.assets.get(asset_key).ok_or_else(|| {
                ComponentError::Invalid(format!(
                    "bundle asset key `{asset_key}` not present in signed manifest for `{name}` {version}"
                ))
            })?;
            validate_asset_filenames(asset)?;
            verify_sha256_hex(asset_bytes, &asset.sha256).map_err(|e| {
                ComponentError::Invalid(format!("{name} {version} ({asset_key}): {e}"))
            })?;
            verified.push(VerifiedImport {
                name: name.clone(),
                version: version.clone(),
                manifest_bytes,
                sig_b64,
                asset_key: asset_key.clone(),
                asset: asset.clone(),
                asset_bytes,
            });
        }
    }

    let mut installed = Vec::new();
    for item in verified {
        let _lock = acquire_component_lock_sync(paths, &item.name)?;
        let bin_path = install_verified_asset(
            paths,
            &item.name,
            &item.version,
            item.manifest_bytes,
            item.sig_b64,
            &item.asset_key,
            &item.asset,
            item.asset_bytes,
        )?;
        installed.push(ImportedComponent {
            name: item.name,
            version: item.version,
            asset_key: item.asset_key,
            bin_path,
        });
    }

    Ok(installed)
}

fn write_executable_atomic(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    let parent = path.parent().context("missing parent directory")?;
    fs::create_dir_all(parent).with_context(|| format!("failed to create {}", parent.display()))?;

    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("invalid destination path")?;
    let part_path = parent.join(format!(".{file_name}.{}.part", std::process::id()));

    let write_res = (|| -> anyhow::Result<()> {
        let mut opts = OpenOptions::new();
        opts.create(true).write(true).truncate(true);
        create_mode(&mut opts, 0o755);
        let mut file = opts
            .open(&part_path)
            .with_context(|| format!("failed to create {}", part_path.display()))?;
        file.write_all(data)
            .with_context(|| format!("failed to write {}", part_path.display()))?;
        file.sync_all()
            .with_context(|| format!("failed to sync {}", part_path.display()))?;
        drop(file);
        fs::rename(&part_path, path).with_context(|| {
            format!(
                "failed to rename {} to {}",
                part_path.display(),
                path.display()
            )
        })?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&part_path);
    }
    write_res
}

fn prune_other_versions(component_dir: &Path, keep_version: &str) {
    let Ok(entries) = fs::read_dir(component_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if name == keep_version || name == "current" || name == ".lock" || name.starts_with('.') {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::InstallMode;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use bytes::Bytes;
    use ed25519_dalek::{Signer, SigningKey};
    use http::{Request, Response, StatusCode};
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto;
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    fn temp_paths(prefix: &str) -> (PathBuf, Paths) {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "kindling-components-test-{prefix}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let paths = Paths::with_root(root.clone(), InstallMode::User);
        paths.ensure_layout().unwrap();
        (root, paths)
    }

    fn raw_asset(url: String, sha256: String, bin: &str) -> ComponentAsset {
        ComponentAsset {
            url,
            sha256,
            bin: bin.to_string(),
            format: None,
            files: None,
            file_sha256s: None,
        }
    }

    fn make_tar_gz(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let enc = GzEncoder::new(Vec::new(), Compression::default());
        let mut tar = Builder::new(enc);
        for (name, data) in entries {
            let mut header = Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o755);
            header.set_cksum();
            tar.append_data(&mut header, *name, *data).unwrap();
        }
        let enc = tar.into_inner().unwrap();
        enc.finish().unwrap()
    }

    async fn spawn_mock_server(
        routes: BTreeMap<String, Vec<u8>>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = Arc::new(routes);
        let handle = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes = Arc::clone(&routes);
                        async move {
                            let path = req.uri().path().to_string();
                            let resp = match routes.get(&path) {
                                Some(body) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body.clone())))
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            };
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), handle)
    }

    fn make_signed_routes(
        base_url: &str,
        key: &SigningKey,
        manifest: &ComponentManifest,
        asset_path: &str,
        asset_bytes: &[u8],
        corrupt_sig: bool,
    ) -> BTreeMap<String, Vec<u8>> {
        let manifest_bytes = serde_json::to_vec_pretty(manifest).unwrap();
        let mut sig_bytes = key.sign(&manifest_bytes).to_bytes();
        if corrupt_sig {
            sig_bytes[0] ^= 0xff;
        }
        let sig_b64 = format!("{}\n", STANDARD.encode(sig_bytes));
        let _ = base_url;

        let mut routes = BTreeMap::new();
        routes.insert(
            format!(
                "/dl/components/{}/{}/manifest.json",
                manifest.name, manifest.version
            ),
            manifest_bytes,
        );
        routes.insert(
            format!(
                "/dl/components/{}/{}/manifest.json.sig",
                manifest.name, manifest.version
            ),
            sig_b64.into_bytes(),
        );
        routes.insert(asset_path.to_string(), asset_bytes.to_vec());
        routes
    }

    fn has_any_installed_file(dir: &Path) -> bool {
        let Ok(entries) = fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            if entry.file_name() == ".lock" {
                continue;
            }
            let p = entry.path();
            if p.is_file() || (p.is_dir() && has_any_installed_file(&p)) {
                return true;
            }
        }
        false
    }

    #[test]
    fn allowlist_includes_all_five_components() {
        for name in ["tesserax", "model-loader", "mentat", "exlr8enc", "realmark"] {
            assert!(is_allowed_component_name(name));
        }
        assert!(!is_allowed_component_name("unknown-bin"));
    }

    #[test]
    fn select_asset_falls_back_from_platform_backend_to_platform_to_any() {
        let mut assets = BTreeMap::new();
        assets.insert(
            "any".to_string(),
            raw_asset(
                "https://app.kindlingai.dev/dl/any".to_string(),
                "0".repeat(64),
                "ripal.py",
            ),
        );
        let manifest = ComponentManifest {
            name: "realmark".to_string(),
            version: "v19".to_string(),
            assets: assets.clone(),
        };
        let (k, a) = select_asset(&manifest, "darwin-arm64", "metal").unwrap();
        assert_eq!(k, "any");
        assert_eq!(a.bin, "ripal.py");

        assets.insert(
            "darwin-arm64".to_string(),
            raw_asset(
                "https://app.kindlingai.dev/dl/plat".to_string(),
                "1".repeat(64),
                "realmark",
            ),
        );
        let manifest_plat = ComponentManifest {
            name: "realmark".to_string(),
            version: "v19".to_string(),
            assets: assets.clone(),
        };
        assert_eq!(
            select_asset(&manifest_plat, "darwin-arm64", "metal")
                .unwrap()
                .0,
            "darwin-arm64"
        );
        assert_eq!(
            select_asset(&manifest_plat, "linux-x64", "cuda").unwrap().0,
            "any"
        );

        assets.insert(
            "darwin-arm64-metal".to_string(),
            raw_asset(
                "https://app.kindlingai.dev/dl/specific".to_string(),
                "2".repeat(64),
                "realmark-metal",
            ),
        );
        let manifest_specific = ComponentManifest {
            name: "realmark".to_string(),
            version: "v19".to_string(),
            assets,
        };
        assert_eq!(
            select_asset(&manifest_specific, "darwin-arm64", "metal")
                .unwrap()
                .0,
            "darwin-arm64-metal"
        );
    }

    #[tokio::test]
    async fn ensure_installs_verifies_and_exports_any_platform_realmark_component() {
        let (root, paths) = temp_paths("realmark-any");
        let (dst_root, dst_paths) = temp_paths("realmark-import");
        let key = SigningKey::from_bytes(&[53u8; 32]);
        let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
        let payload = b"#!/usr/bin/env python3\nprint('ripal-v19')\n";

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let mut assets = BTreeMap::new();
        assets.insert(
            "any".to_string(),
            raw_asset(
                format!("{base_url}/dl/components/realmark/v19/any/ripal.py"),
                sha256_hex(payload),
                "ripal.py",
            ),
        );
        let manifest = ComponentManifest {
            name: COMPONENT_REALMARK.to_string(),
            version: "v19".to_string(),
            assets,
        };
        let mut routes = make_signed_routes(
            &base_url,
            &key,
            &manifest,
            "/dl/components/realmark/v19/any/ripal.py",
            payload,
            false,
        );
        let ptr_bytes = serde_json::to_vec(&ComponentChannelPointer {
            name: COMPONENT_REALMARK.to_string(),
            version: "v19".to_string(),
        })
        .unwrap();
        let ptr_sig = STANDARD.encode(key.sign(&ptr_bytes).to_bytes());
        routes.insert("/dl/components/realmark/stable.json".to_string(), ptr_bytes);
        routes.insert(
            "/dl/components/realmark/stable.json.sig".to_string(),
            ptr_sig.into_bytes(),
        );

        let routes = Arc::new(routes);
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes = Arc::clone(&routes);
                        async move {
                            let path = req.uri().path().to_string();
                            let resp = match routes.get(&path) {
                                Some(body) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body.clone())))
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            };
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client = Client::builder().no_proxy().build().unwrap();
        let bin_path = ensure_with_config(
            &client,
            &base_url,
            &paths,
            COMPONENT_REALMARK,
            "latest",
            "metal",
            "darwin-arm64",
            &pubkey,
        )
        .await
        .unwrap();

        let expected_path = paths
            .component_version_dir(COMPONENT_REALMARK, "v19")
            .join("ripal.py");
        assert_eq!(bin_path, expected_path);
        assert_eq!(fs::read(&bin_path).unwrap(), payload);
        #[cfg(unix)]
        assert_eq!(mode_of(&bin_path), 0o755);
        assert_eq!(
            latest_installed_component_bin(&paths, COMPONENT_REALMARK),
            Some(expected_path.clone())
        );

        let checks = verify_components(&paths, &pubkey);
        assert_eq!(checks.len(), 1);
        assert!(checks[0].ok, "verify failed: {:?}", checks[0]);

        // Export from cache and import into fresh state dir offline.
        let bundle = root.join("realmark-bundle.tar.gz");
        let count = export_components_from_cache(
            &paths,
            &[COMPONENT_REALMARK.to_string()],
            &bundle,
            &pubkey,
        )
        .unwrap();
        assert_eq!(count, 1);

        let imported = import_components(&bundle, &dst_paths, &pubkey).unwrap();
        assert_eq!(imported.len(), 1);
        assert_eq!(imported[0].name, COMPONENT_REALMARK);
        assert_eq!(imported[0].version, "v19");
        assert_eq!(imported[0].asset_key, "any");
        assert_eq!(fs::read(&imported[0].bin_path).unwrap(), payload);
        #[cfg(unix)]
        assert_eq!(mode_of(&imported[0].bin_path), 0o755);

        // Online portal export also selects "any" asset across any platform/backend.
        let portal_bundle = root.join("realmark-portal.tar.gz");
        let portal_count = export_components_from_portal(
            &client,
            &base_url,
            &[(COMPONENT_REALMARK.to_string(), "v19".to_string())],
            "linux-x64",
            "cuda",
            &portal_bundle,
            &pubkey,
        )
        .await
        .unwrap();
        assert_eq!(portal_count, 1);

        server.abort();
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&dst_root);
    }

    #[tokio::test]
    async fn ensure_downloads_verifies_sets_mode_and_prunes_old_versions() {
        let (root, paths) = temp_paths("happy");
        let old_dir = paths.component_version_dir("exlr8enc", "0000old");
        fs::create_dir_all(&old_dir).unwrap();
        fs::write(old_dir.join("exlr8enc"), b"old").unwrap();

        let key = SigningKey::from_bytes(&[11u8; 32]);
        let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
        let payload = b"#!/bin/sh\necho ok\n";

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let mut assets = BTreeMap::new();
        assets.insert(
            "linux-x64-intel".to_string(),
            raw_asset(
                format!("{base_url}/bin/exlr8enc"),
                sha256_hex(payload),
                "exlr8enc",
            ),
        );
        let manifest = ComponentManifest {
            name: "exlr8enc".to_string(),
            version: "abc123".to_string(),
            assets,
        };
        let routes = Arc::new(make_signed_routes(
            &base_url,
            &key,
            &manifest,
            "/bin/exlr8enc",
            payload,
            false,
        ));
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes = Arc::clone(&routes);
                        async move {
                            let path = req.uri().path().to_string();
                            let resp = match routes.get(&path) {
                                Some(body) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body.clone())))
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            };
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client = Client::builder().no_proxy().build().unwrap();
        let bin_path = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "abc123",
            "intel",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap();

        assert_eq!(
            bin_path,
            paths
                .component_version_dir("exlr8enc", "abc123")
                .join("exlr8enc")
        );
        assert_eq!(fs::read(&bin_path).unwrap(), payload);
        #[cfg(unix)]
        assert_eq!(mode_of(&bin_path), 0o755);
        assert!(!old_dir.exists(), "old version directory should be pruned");
        assert_eq!(
            read_component_current_version(&paths, "exlr8enc").as_deref(),
            Some("abc123")
        );
        assert!(paths.component_lock_file("exlr8enc").is_file());

        // Verify passes on installed component.
        let checks = verify_components(&paths, &pubkey);
        assert_eq!(checks.len(), 1);
        assert!(checks[0].ok, "expected verify ok: {:?}", checks[0]);

        server.abort();

        // Cached fast path works even after server stops.
        let cached_path = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "abc123",
            "intel",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap();
        assert_eq!(cached_path, bin_path);

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn ensure_supports_platform_fallback_keying_and_tar_gz_extraction() {
        let (root, paths) = temp_paths("platform-tar");
        let key = SigningKey::from_bytes(&[31u8; 32]);
        let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());

        let mentatd_bytes = b"#!/bin/sh\necho mentatd\n";
        let serve_bytes = b"#!/bin/sh\necho mentatd-serve\n";
        let tarball = make_tar_gz(&[
            ("mentat-0.28.0/mentatd", mentatd_bytes),
            ("mentat-0.28.0/mentatd-serve", serve_bytes),
            ("mentat-0.28.0/README.md", b"ignored"),
        ]);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let mut file_hashes = BTreeMap::new();
        file_hashes.insert("mentatd".to_string(), sha256_hex(mentatd_bytes));
        file_hashes.insert("mentatd-serve".to_string(), sha256_hex(serve_bytes));

        let mut assets = BTreeMap::new();
        // Platform-only key (no `-cuda` / `-host` suffix).
        assets.insert(
            "linux-x64".to_string(),
            ComponentAsset {
                url: format!("{base_url}/assets/mentat-0.28.0-linux-x64.tar.gz"),
                sha256: sha256_hex(&tarball),
                bin: "mentatd".to_string(),
                format: Some("tar.gz".to_string()),
                files: Some(vec!["mentatd".to_string(), "mentatd-serve".to_string()]),
                file_sha256s: Some(file_hashes),
            },
        );
        let manifest = ComponentManifest {
            name: "mentat".to_string(),
            version: "0.28.0".to_string(),
            assets,
        };
        let routes = Arc::new(make_signed_routes(
            &base_url,
            &key,
            &manifest,
            "/assets/mentat-0.28.0-linux-x64.tar.gz",
            &tarball,
            false,
        ));
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes = Arc::clone(&routes);
                        async move {
                            let path = req.uri().path().to_string();
                            let resp = match routes.get(&path) {
                                Some(body) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body.clone())))
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            };
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client = Client::builder().no_proxy().build().unwrap();
        let bin_path = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "mentat",
            "0.28.0",
            "host",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap();

        let vdir = paths.component_version_dir("mentat", "0.28.0");
        assert_eq!(bin_path, vdir.join("mentatd"));
        assert_eq!(fs::read(vdir.join("mentatd")).unwrap(), mentatd_bytes);
        assert_eq!(fs::read(vdir.join("mentatd-serve")).unwrap(), serve_bytes);
        assert!(!vdir.join("README.md").exists());
        #[cfg(unix)]
        assert_eq!(mode_of(&vdir.join("mentatd")), 0o755);
        #[cfg(unix)]
        assert_eq!(mode_of(&vdir.join("mentatd-serve")), 0o755);

        let checks = verify_components(&paths, &pubkey);
        assert_eq!(checks.len(), 1);
        assert!(
            checks[0].ok,
            "tar.gz component verification failed: {:?}",
            checks[0]
        );

        // Tampering with extracted binary fails verification.
        fs::write(vdir.join("mentatd-serve"), b"tampered").unwrap();
        let checks_tampered = verify_components(&paths, &pubkey);
        assert!(!checks_tampered[0].ok);

        server.abort();
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn extract_tarball_rejects_path_traversal_and_symlinks() {
        let (root, paths) = temp_paths("traversal");
        let dest = paths.component_version_dir("tesserax", "0.6.12");

        // 1. Path traversal with `..` in header bytes.
        let mut raw_tar = Vec::new();
        {
            let mut header = Header::new_gnu();
            header.set_size(4);
            header.set_mode(0o755);
            // Write raw `../tesserax` directly into the GNU name field (bytes 0..100).
            let raw_bytes = header.as_mut_bytes();
            let bad = b"../tesserax";
            raw_bytes[..bad.len()].copy_from_slice(bad);
            header.set_cksum();
            raw_tar.extend_from_slice(header.as_bytes());
            raw_tar.extend_from_slice(b"evil");
            raw_tar.resize(raw_tar.len() + (512 - 4), 0);
            raw_tar.resize(raw_tar.len() + 1024, 0);
        }
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(&raw_tar).unwrap();
        let traversal_gz = enc.finish().unwrap();

        let err = extract_tarball_binaries(&traversal_gz, &dest, &["tesserax"]).unwrap_err();
        assert!(err.to_string().contains("traversal"), "got: {err}");
        assert!(!dest.exists());

        // 2. Symlink entry must be rejected.
        let enc = GzEncoder::new(Vec::new(), Compression::default());
        let mut tar = Builder::new(enc);
        let mut link_hdr = Header::new_gnu();
        link_hdr.set_entry_type(tar::EntryType::Symlink);
        link_hdr.set_size(0);
        link_hdr.set_mode(0o777);
        link_hdr.set_cksum();
        tar.append_link(&mut link_hdr, "tesserax", "/etc/passwd")
            .unwrap();
        let symlink_gz = tar.into_inner().unwrap().finish().unwrap();

        let err = extract_tarball_binaries(&symlink_gz, &dest, &["tesserax"]).unwrap_err();
        assert!(err.to_string().contains("non-file"), "got: {err}");
        assert!(!dest.exists());

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn export_and_import_verify_signature_and_sha256() {
        let (src_root, src_paths) = temp_paths("export-src");
        let (dst_root, dst_paths) = temp_paths("import-dst");
        let key = SigningKey::from_bytes(&[41u8; 32]);
        let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
        let other_key = SigningKey::from_bytes(&[99u8; 32]);
        let other_pubkey = ReleaseKeyring::from_ed25519(other_key.verifying_key().to_bytes());
        let payload = b"#!/bin/sh\necho tesserax-0.6.12\n";

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let mut assets = BTreeMap::new();
        assets.insert(
            "darwin-arm64".to_string(),
            raw_asset(
                format!("{base_url}/assets/tesserax"),
                sha256_hex(payload),
                "tesserax",
            ),
        );
        let manifest = ComponentManifest {
            name: "tesserax".to_string(),
            version: "0.6.12".to_string(),
            assets,
        };
        let routes = Arc::new(make_signed_routes(
            &base_url,
            &key,
            &manifest,
            "/assets/tesserax",
            payload,
            false,
        ));
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes = Arc::clone(&routes);
                        async move {
                            let path = req.uri().path().to_string();
                            let resp = match routes.get(&path) {
                                Some(body) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body.clone())))
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            };
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client = Client::builder().no_proxy().build().unwrap();
        let bundle_path = src_root.join("bundle.tar.gz");
        let count = export_components_from_portal(
            &client,
            &base_url,
            &[("tesserax".to_string(), "0.6.12".to_string())],
            "darwin-arm64",
            "metal",
            &bundle_path,
            &pubkey,
        )
        .await
        .unwrap();
        assert_eq!(count, 1);
        server.abort();

        // Wrong pubkey must reject import leaving destination clean.
        let err = import_components(&bundle_path, &dst_paths, &other_pubkey).unwrap_err();
        assert!(err.to_string().contains("signature"), "got: {err}");
        assert!(!has_any_installed_file(&dst_paths.components_dir()));

        // Correct pubkey succeeds completely offline.
        let imported = import_components(&bundle_path, &dst_paths, &pubkey).unwrap();
        assert_eq!(imported.len(), 1);
        assert_eq!(imported[0].name, "tesserax");
        assert_eq!(imported[0].version, "0.6.12");
        assert_eq!(fs::read(&imported[0].bin_path).unwrap(), payload);
        assert_eq!(
            read_component_current_version(&dst_paths, "tesserax").as_deref(),
            Some("0.6.12")
        );

        // Cache export from dst_paths also works offline.
        let re_export = dst_root.join("re-export.tar.gz");
        let re_count = export_components_from_cache(
            &dst_paths,
            &["tesserax".to_string()],
            &re_export,
            &pubkey,
        )
        .unwrap();
        assert_eq!(re_count, 1);

        let _ = src_paths;
        let _ = fs::remove_dir_all(&src_root);
        let _ = fs::remove_dir_all(&dst_root);
    }

    #[test]
    fn missing_runtime_dll_invalidates_the_managed_binary() {
        let (root, paths) = temp_paths("missing-dll");
        let dir = paths.component_version_dir(COMPONENT_TESSERAX, "1.0.0");
        fs::create_dir_all(&dir).unwrap();
        let bin = crate::paths::TESSERAX_BIN;
        fs::write(dir.join(bin), b"binary").unwrap();
        let meta = serde_json::json!({
            "asset_key": "windows-x64", "format": "tar.gz", "bin": bin,
            "files": { (bin): "hash", "nvrtc.dll": "hash" }
        });
        fs::write(dir.join(INSTALLED_META_FILENAME), meta.to_string()).unwrap();
        repoint_component_current(&paths, COMPONENT_TESSERAX, "1.0.0").unwrap();
        let resolve = || crate::resolve_tesserax_bin_from(&paths, None, None, None, None);
        assert_eq!(resolve(), None);
        let older = paths.component_version_dir(COMPONENT_TESSERAX, "0.9.0");
        fs::create_dir_all(&older).unwrap();
        fs::write(older.join(bin), b"older").unwrap();
        let fallback = resolve().unwrap();
        assert_eq!(fallback, older.join(bin));
        assert_eq!(
            crate::resolve_installed_tesserax_version(&paths, Some(&fallback)),
            "0.9.0"
        );
        fs::write(dir.join("nvrtc.dll"), b"runtime").unwrap();
        assert_eq!(
            resolve(),
            Some(paths.component_current_link(COMPONENT_TESSERAX).join(bin))
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn prune_keeps_active_and_newest_versions() {
        let (root, paths) = temp_paths("prune");
        for ver in ["0.6.10", "0.6.11", "0.6.12"] {
            let vdir = paths.component_version_dir("tesserax", ver);
            fs::create_dir_all(&vdir).unwrap();
            fs::write(vdir.join("tesserax"), vec![0u8; 1024]).unwrap();
        }
        repoint_component_current(&paths, "tesserax", "0.6.11").unwrap();

        let report = prune_components(&paths, 1).unwrap();
        assert_eq!(report.removed.len(), 2);
        assert!(report.total_freed_bytes >= 2048);
        assert!(paths.component_version_dir("tesserax", "0.6.11").is_dir());
        assert!(!paths.component_version_dir("tesserax", "0.6.10").exists());
        assert!(!paths.component_version_dir("tesserax", "0.6.12").exists());
        assert_eq!(
            read_component_current_version(&paths, "tesserax").as_deref(),
            Some("0.6.11")
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn ensure_rejects_bad_sig_name_version_sha_and_missing_asset_leaving_no_file() {
        let key = SigningKey::from_bytes(&[22u8; 32]);
        let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
        let payload = b"binary-payload";
        let client = Client::builder().no_proxy().build().unwrap();

        // 1. Bad signature
        {
            let (root, paths) = temp_paths("bad-sig");
            let mut assets = BTreeMap::new();
            assets.insert(
                "linux-x64-cuda".to_string(),
                raw_asset(
                    "https://example.invalid/bin".to_string(),
                    sha256_hex(payload),
                    "exlr8enc",
                ),
            );
            let manifest = ComponentManifest {
                name: "exlr8enc".to_string(),
                version: "v1".to_string(),
                assets,
            };
            let routes = make_signed_routes("", &key, &manifest, "/bin", payload, true);
            let (base_url, srv) = spawn_mock_server(routes).await;
            let err = ensure_with_config(
                &client,
                &base_url,
                &paths,
                "exlr8enc",
                "v1",
                "cuda",
                "linux-x64",
                &pubkey,
            )
            .await
            .unwrap_err();
            assert!(!err.is_unsupported());
            assert!(!has_any_installed_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }

        // 2. Name mismatch
        {
            let (root, paths) = temp_paths("name-mismatch");
            let manifest = ComponentManifest {
                name: "model-loader".to_string(),
                version: "v1".to_string(),
                assets: BTreeMap::new(),
            };
            let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
            let sig_b64 = STANDARD.encode(key.sign(&manifest_bytes).to_bytes());
            let mut routes = BTreeMap::new();
            routes.insert(
                "/dl/components/exlr8enc/v1/manifest.json".to_string(),
                manifest_bytes,
            );
            routes.insert(
                "/dl/components/exlr8enc/v1/manifest.json.sig".to_string(),
                sig_b64.into_bytes(),
            );
            let (base_url, srv) = spawn_mock_server(routes).await;
            let err = ensure_with_config(
                &client,
                &base_url,
                &paths,
                "exlr8enc",
                "v1",
                "cuda",
                "linux-x64",
                &pubkey,
            )
            .await
            .unwrap_err();
            assert!(!err.is_unsupported());
            assert!(!has_any_installed_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }

        // 3. Version mismatch
        {
            let (root, paths) = temp_paths("version-mismatch");
            let manifest = ComponentManifest {
                name: "exlr8enc".to_string(),
                version: "v2".to_string(),
                assets: BTreeMap::new(),
            };
            let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
            let sig_b64 = STANDARD.encode(key.sign(&manifest_bytes).to_bytes());
            let mut routes = BTreeMap::new();
            routes.insert(
                "/dl/components/exlr8enc/v1/manifest.json".to_string(),
                manifest_bytes,
            );
            routes.insert(
                "/dl/components/exlr8enc/v1/manifest.json.sig".to_string(),
                sig_b64.into_bytes(),
            );
            let (base_url, srv) = spawn_mock_server(routes).await;
            let err = ensure_with_config(
                &client,
                &base_url,
                &paths,
                "exlr8enc",
                "v1",
                "cuda",
                "linux-x64",
                &pubkey,
            )
            .await
            .unwrap_err();
            assert!(!err.is_unsupported());
            assert!(!has_any_installed_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }

        // 4. SHA-256 mismatch
        {
            let (root, paths) = temp_paths("sha-mismatch");
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
            let mut assets = BTreeMap::new();
            assets.insert(
                "linux-x64-cuda".to_string(),
                raw_asset(
                    format!("{base_url}/bin/exlr8enc"),
                    "0".repeat(64),
                    "exlr8enc",
                ),
            );
            let manifest = ComponentManifest {
                name: "exlr8enc".to_string(),
                version: "v1".to_string(),
                assets,
            };
            let routes = Arc::new(make_signed_routes(
                &base_url,
                &key,
                &manifest,
                "/bin/exlr8enc",
                payload,
                false,
            ));
            let srv = tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let routes = Arc::clone(&routes);
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let routes = Arc::clone(&routes);
                            async move {
                                let path = req.uri().path().to_string();
                                let resp = match routes.get(&path) {
                                    Some(body) => Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from(body.clone())))
                                        .unwrap(),
                                    None => Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::from_static(b"not found")))
                                        .unwrap(),
                                };
                                Ok::<_, Infallible>(resp)
                            }
                        });
                        let _ = auto::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            });

            let err = ensure_with_config(
                &client,
                &base_url,
                &paths,
                "exlr8enc",
                "v1",
                "cuda",
                "linux-x64",
                &pubkey,
            )
            .await
            .unwrap_err();
            assert!(!err.is_unsupported());
            assert!(!has_any_installed_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }

        // 5. Missing platform-backend and platform asset => ComponentError::Unsupported
        {
            let (root, paths) = temp_paths("missing-asset");
            let mut assets = BTreeMap::new();
            assets.insert(
                "linux-arm64-cuda".to_string(),
                raw_asset(
                    "https://app.kindlingai.dev/dl/components/exlr8enc/v1/bin".to_string(),
                    sha256_hex(payload),
                    "exlr8enc",
                ),
            );
            let manifest = ComponentManifest {
                name: "exlr8enc".to_string(),
                version: "v1".to_string(),
                assets,
            };
            let routes = make_signed_routes("", &key, &manifest, "/bin", payload, false);
            let (base_url, srv) = spawn_mock_server(routes).await;
            let err = ensure_with_config(
                &client,
                &base_url,
                &paths,
                "exlr8enc",
                "v1",
                "rocm",
                "linux-x64",
                &pubkey,
            )
            .await
            .unwrap_err();
            assert!(err.is_unsupported(), "expected Unsupported, got {err}");
            assert!(!has_any_installed_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }
    }

    #[tokio::test]
    async fn ensure_resolves_latest_channel_alias_and_falls_back_to_cache_offline() {
        let (root, paths) = temp_paths("latest-channel");
        let key = SigningKey::from_bytes(&[43u8; 32]);
        let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
        let payload = b"#!/bin/sh\necho exlr8enc-v0.4.2\n";

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let mut assets = BTreeMap::new();
        assets.insert(
            "linux-x64-cuda".to_string(),
            raw_asset(
                format!("{base_url}/assets/exlr8enc-0.4.2"),
                sha256_hex(payload),
                "exlr8enc",
            ),
        );
        let manifest = ComponentManifest {
            name: "exlr8enc".to_string(),
            version: "0.4.2".to_string(),
            assets,
        };
        let mut routes = make_signed_routes(
            "",
            &key,
            &manifest,
            "/assets/exlr8enc-0.4.2",
            payload,
            false,
        );

        let ptr_bytes = serde_json::to_vec(&ComponentChannelPointer {
            name: "exlr8enc".to_string(),
            version: "0.4.2".to_string(),
        })
        .unwrap();
        let ptr_sig = STANDARD.encode(key.sign(&ptr_bytes).to_bytes());
        routes.insert("/dl/components/exlr8enc/stable.json".to_string(), ptr_bytes);
        routes.insert(
            "/dl/components/exlr8enc/stable.json.sig".to_string(),
            ptr_sig.into_bytes(),
        );

        let routes = std::sync::Arc::new(routes);
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let routes_clone = std::sync::Arc::clone(&routes);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes_inner = std::sync::Arc::clone(&routes_clone);
                        async move {
                            let path = req.uri().path();
                            let resp = match routes_inner.get(path) {
                                Some(body) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body.clone())))
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            };
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let client = Client::builder().no_proxy().build().unwrap();
        let bin_path = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "latest",
            "cuda",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap();

        assert_eq!(
            bin_path,
            paths
                .component_version_dir("exlr8enc", "0.4.2")
                .join("exlr8enc")
        );
        assert_eq!(fs::read(&bin_path).unwrap(), payload);
        assert_eq!(
            read_component_current_version(&paths, "exlr8enc").as_deref(),
            Some("0.4.2")
        );

        // Stopping the server exercises the offline cached fallback for "latest".
        server.abort();
        let cached = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "latest",
            "cuda",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap();
        assert_eq!(cached, bin_path);

        // Tampered channel pointer signature must still fail closed even when cached.
        let mut bad_routes = BTreeMap::new();
        bad_routes.insert(
            "/dl/components/exlr8enc/stable.json".to_string(),
            serde_json::to_vec(&ComponentChannelPointer {
                name: "exlr8enc".to_string(),
                version: "0.4.3".to_string(),
            })
            .unwrap(),
        );
        bad_routes.insert(
            "/dl/components/exlr8enc/stable.json.sig".to_string(),
            STANDARD.encode([0u8; 64]).into_bytes(),
        );
        let (bad_url, bad_srv) = spawn_mock_server(bad_routes).await;
        let err = ensure_with_config(
            &client,
            &bad_url,
            &paths,
            "exlr8enc",
            "latest",
            "cuda",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ComponentError::Invalid(_)),
            "expected Invalid signature error, got {err}"
        );
        bad_srv.abort();

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn ensure_and_verify_support_mldsa87_signed_components_and_channel_pointers() {
        let (root, paths) = temp_paths("mldsa87-comp");
        let seed = [0x5Au8; 32];
        let keyring =
            ReleaseKeyring::from_mldsa87(vec![crate::update::derive_mldsa87_pubkey(&seed)]);
        let payload = b"#!/bin/sh\necho pq-component\n";

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let mut assets = BTreeMap::new();
        assets.insert(
            "linux-x64-cuda".to_string(),
            raw_asset(
                format!("{base_url}/assets/tesserax-pq"),
                sha256_hex(payload),
                "tesserax",
            ),
        );
        let manifest = ComponentManifest {
            name: COMPONENT_TESSERAX.to_string(),
            version: "0.7.0".to_string(),
            assets,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
        let manifest_sig = crate::update::sign_manifest_mldsa87(&seed, &manifest_bytes);

        let ptr_bytes = serde_json::to_vec(&ComponentChannelPointer {
            name: COMPONENT_TESSERAX.to_string(),
            version: "0.7.0".to_string(),
        })
        .unwrap();
        let ptr_sig = crate::update::sign_manifest_mldsa87(&seed, &ptr_bytes);

        let mut routes = BTreeMap::new();
        routes.insert("/dl/components/tesserax/stable.json".to_string(), ptr_bytes);
        routes.insert(
            "/dl/components/tesserax/stable.json.sig".to_string(),
            ptr_sig.into_bytes(),
        );
        routes.insert(
            "/dl/components/tesserax/0.7.0/manifest.json".to_string(),
            manifest_bytes,
        );
        routes.insert(
            "/dl/components/tesserax/0.7.0/manifest.json.sig".to_string(),
            manifest_sig.into_bytes(),
        );
        routes.insert("/assets/tesserax-pq".to_string(), payload.to_vec());

        let routes = std::sync::Arc::new(routes);
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes_clone = std::sync::Arc::clone(&routes);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes_inner = std::sync::Arc::clone(&routes_clone);
                        async move {
                            let resp = match routes_inner.get(req.uri().path()) {
                                Some(body) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body.clone())))
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            };
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let client = Client::builder().no_proxy().build().unwrap();
        let bin_path = ensure_with_config(
            &client,
            &base_url,
            &paths,
            COMPONENT_TESSERAX,
            "latest",
            "cuda",
            "linux-x64",
            &keyring,
        )
        .await
        .expect("ML-DSA-87 signed component must install");
        assert_eq!(fs::read(&bin_path).unwrap(), payload);

        let checks = verify_components(&paths, &keyring);
        assert_eq!(checks.len(), 1);
        assert!(checks[0].ok, "verify failed: {:?}", checks[0]);
        assert!(
            checks[0].message.contains("ml-dsa-87"),
            "expected ml-dsa-87 in verify message, got: {}",
            checks[0].message
        );

        server.abort();
        let _ = fs::remove_dir_all(&root);
    }
}

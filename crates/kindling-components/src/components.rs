use self::ensure as ensure_component;
use crate::loader::IfaceProvider;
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
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Cursor, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tar::{Archive, Builder, Header};
use tokio::sync::{RwLock, watch};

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

fn select_asset<'a>(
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

fn acquire_component_lock_sync(paths: &Paths, name: &str) -> Result<File, ComponentError> {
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
    // The lock is released when the returned file is dropped.
    file.lock().map_err(|err| {
        ComponentError::Other(anyhow!(
            "failed to lock component lock {}: {err}",
            lock_path.display()
        ))
    })?;
    Ok(file)
}

async fn acquire_component_lock(paths: &Paths, name: &str) -> Result<File, ComponentError> {
    let paths_clone = paths.clone();
    let name_owned = name.to_string();
    tokio::task::spawn_blocking(move || acquire_component_lock_sync(&paths_clone, &name_owned))
        .await
        .map_err(|e| ComponentError::Other(anyhow!("component lock task failed: {e}")))?
}

/// Latest signed version of `name` on `channel`.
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

/// [`resolve_channel_version`], with `canary` falling back to `stable`.
pub async fn channel_version_fallback(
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

/// Channel version with `stable` fallback, or `fallback` if unreachable.
pub async fn component_channel_fallback(
    client: &Client,
    portal_url: &str,
    name: &str,
    channel: &str,
    fallback: &str,
    keyring: &ReleaseKeyring,
) -> String {
    match channel_version_fallback(client, portal_url, name, channel, keyring).await {
        Ok(ver) => ver,
        Err(_) => fallback.to_string(),
    }
}

/// Installs signed `<state>/components/<name>/<version>/<bin>` (0755), returns path.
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

    let (manifest, _) = parse_verified_manifest(&manifest_bytes, &sig_b64, keyring, name, version)?;

    let Some((asset_key, asset)) = select_asset(&manifest, platform, backend) else {
        return Err(ComponentError::Unsupported(format!(
            "component `{name}` {version} has no asset for `{platform}-{backend}`, `{platform}`, or `any`"
        )));
    };
    let asset_key = asset_key.to_string();
    let asset = asset.clone();

    validate_asset_filenames(&asset)?;

    let dest_path = version_dir.join(&asset.bin);
    if target_files_exist(&version_dir, &asset) {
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

fn target_files_exist(version_dir: &Path, asset: &ComponentAsset) -> bool {
    asset
        .target_files()
        .iter()
        .all(|f| version_dir.join(f).is_file())
}

fn parse_verified_manifest(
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

/// Extracts `expected_files` (0755). Rejects traversal, links, duplicates.
fn extract_tarball_binaries(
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

pub(crate) async fn handle_crash<S>(
    crash_times: &mut VecDeque<Instant>,
    stop_rx: &mut watch::Receiver<bool>,
    state: &RwLock<S>,
    starting: S,
    error: S,
) -> bool {
    const CRASH_WINDOW: Duration = Duration::from_secs(600);
    const CRASH_BACKOFF_SECS: [u64; 5] = [2, 4, 8, 16, 32];
    const MAX_CRASHES_IN_WINDOW: usize = 6;
    let now = Instant::now();
    crash_times.push_back(now);
    while let Some(&front) = crash_times.front() {
        if now.duration_since(front) > CRASH_WINDOW {
            crash_times.pop_front();
        } else {
            break;
        }
    }

    if crash_times.len() >= MAX_CRASHES_IN_WINDOW {
        *state.write().await = error;
        return false;
    }

    *state.write().await = starting;
    let idx = crash_times
        .len()
        .saturating_sub(1)
        .min(CRASH_BACKOFF_SECS.len() - 1);
    let delay = Duration::from_secs(CRASH_BACKOFF_SECS[idx]);
    tokio::select! {
        _ = tokio::time::sleep(delay) => !*stop_rx.borrow(),
        _ = stop_rx.changed() => !*stop_rx.borrow(),
    }
}

pub struct ManagerDeps {
    pub(crate) paths: Paths,
    portal_url: String,
    backend: String,
    components: Arc<dyn ComponentResolver>,
    pub(crate) allow_loopback: bool,
    pub(crate) iface_provider: IfaceProvider,
}

impl ManagerDeps {
    pub(crate) fn new(paths: Paths, portal_url: String, backend: String) -> Self {
        Self::custom(
            paths,
            portal_url,
            backend,
            Arc::new(DefaultComponentResolver),
            cfg!(debug_assertions),
            Arc::new(crate::net::interfaces),
        )
    }

    pub fn custom(
        paths: Paths,
        portal_url: String,
        backend: String,
        components: Arc<dyn ComponentResolver>,
        allow_loopback: bool,
        iface_provider: IfaceProvider,
    ) -> Self {
        Self {
            paths,
            portal_url: portal_url.trim_end_matches('/').to_string(),
            backend,
            components,
            allow_loopback,
            iface_provider,
        }
    }

    pub(crate) async fn ensure(
        &self,
        name: &str,
        version: &str,
    ) -> Result<PathBuf, ComponentError> {
        self.components
            .ensure_component(&self.portal_url, &self.paths, name, version, &self.backend)
            .await
    }
}

pub trait ComponentResolver: Send + Sync {
    fn ensure_component<'a>(
        &'a self,
        portal_url: &'a str,
        paths: &'a Paths,
        name: &'a str,
        version: &'a str,
        backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PathBuf, ComponentError>> + Send + 'a>>;
}

pub struct DefaultComponentResolver;

impl ComponentResolver for DefaultComponentResolver {
    fn ensure_component<'a>(
        &'a self,
        portal_url: &'a str,
        paths: &'a Paths,
        name: &'a str,
        version: &'a str,
        backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PathBuf, ComponentError>> + Send + 'a>> {
        Box::pin(ensure_component(portal_url, paths, name, version, backend))
    }
}

mod installed;
pub use installed::*;

#[cfg(test)]
mod components_test;

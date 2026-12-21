use super::*;
pub fn repoint_component_current(paths: &Paths, name: &str, version: &str) -> anyhow::Result<()> {
    if !is_allowed_component_name(name) {
        anyhow::bail!("unknown component `{name}`");
    }
    if !is_valid_component_version(version) {
        anyhow::bail!("invalid component version `{version}`");
    }

    let comp_dir = paths.component_dir(name);
    ensure_service_dir(&comp_dir)?;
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

fn list_installed_versions(paths: &Paths, name: &str) -> Vec<String> {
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
        parse_verified_manifest(&manifest_bytes, &sig_b64, keyring, name, version)?;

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

/// Exports verified (Ed25519, SHA-256) portal components into an airgap bundle.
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
            parse_verified_manifest(&manifest_bytes, &sig_b64, keyring, name, version)?;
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

/// Bundles installed components after verifying signatures and hashes.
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
        let (manifest, _) =
            parse_verified_manifest(&manifest_bytes, &sig_b64, keyring, name, &version)?;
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

/// Imports an airgap bundle, re-verifying signatures and hashes.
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
            "component bundle has no components".to_string(),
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
            parse_verified_manifest(manifest_bytes, sig_b64, keyring, name, version)?;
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

pub(super) fn write_executable_atomic(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    let parent = path.parent().context("missing parent directory")?;
    ensure_service_dir(parent).with_context(|| format!("failed to create {}", parent.display()))?;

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
        hand_to_service(&file, path)?;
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

pub(super) fn prune_other_versions(component_dir: &Path, keep_version: &str) {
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

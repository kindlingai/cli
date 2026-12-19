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
    let url = format!("http://{}", listener.local_addr().unwrap());
    (url, serve_routes(listener, routes))
}

fn serve_routes(
    listener: TcpListener,
    routes: BTreeMap<String, Vec<u8>>,
) -> tokio::task::JoinHandle<()> {
    let routes = Arc::new(routes);
    tokio::spawn(async move {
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
    })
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

fn signing_keys(seed: u8) -> (SigningKey, ReleaseKeyring) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let ring = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    (key, ring)
}

async fn portal() -> (TcpListener, String, Client) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let client = Client::builder().no_proxy().build().unwrap();
    (listener, url, client)
}

fn single_asset(name: &str, version: &str, key: &str, asset: ComponentAsset) -> ComponentManifest {
    ComponentManifest {
        name: name.into(),
        version: version.into(),
        assets: BTreeMap::from([(key.into(), asset)]),
    }
}

fn assert_binary(path: &Path, expected: &[u8]) {
    assert_eq!(fs::read(path).unwrap(), expected, "{path:?}");
    #[cfg(unix)]
    assert_eq!(mode_of(path), 0o755, "{path:?}");
}

fn assert_verified(paths: &Paths, ring: &ReleaseKeyring) {
    let checks = verify_components(paths, ring);
    assert_eq!(checks.len(), 1);
    assert!(checks[0].ok, "verify failed: {:?}", checks[0]);
}

fn import_one(
    bundle: &Path,
    paths: &Paths,
    ring: &ReleaseKeyring,
    (name, version): (&str, &str),
    payload: &[u8],
) -> ImportedComponent {
    let mut imported = import_components(bundle, paths, ring).unwrap();
    assert_eq!(imported.len(), 1);
    let item = imported.remove(0);
    assert_eq!(item.name, name);
    assert_eq!(item.version, version);
    assert_eq!(fs::read(&item.bin_path).unwrap(), payload);
    item
}

async fn export_one(
    client: &Client,
    url: &str,
    spec: (&str, &str),
    (platform, backend): (&str, &str),
    bundle: &Path,
    ring: &ReleaseKeyring,
) {
    let specs = [(spec.0.to_owned(), spec.1.to_owned())];
    let count = export_components_from_portal(client, url, &specs, platform, backend, bundle, ring)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

fn binary_routes(
    url: &str,
    key: &SigningKey,
    (name, version): (&str, &str),
    (target, path, bin): (&str, &str, &str),
    payload: &[u8],
) -> BTreeMap<String, Vec<u8>> {
    let asset = raw_asset(format!("{url}{path}"), sha256_hex(payload), bin);
    let manifest = single_asset(name, version, target, asset);
    make_signed_routes(url, key, &manifest, path, payload, false)
}

async fn install(
    client: &Client,
    url: &str,
    paths: &Paths,
    ring: &ReleaseKeyring,
    (name, version): (&str, &str),
    (platform, backend): (&str, &str),
) -> PathBuf {
    ensure_with_config(client, url, paths, name, version, backend, platform, ring)
        .await
        .unwrap()
}

fn export_cache(paths: &Paths, name: &str, bundle: &Path, ring: &ReleaseKeyring) {
    let count = export_components_from_cache(paths, &[name.into()], bundle, ring).unwrap();
    assert_eq!(count, 1);
}

fn write_cached(paths: &Paths, name: &str, version: &str, bin: &str, bytes: &[u8]) -> PathBuf {
    let dir = paths.component_version_dir(name, version);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(bin), bytes).unwrap();
    dir
}

fn assert_current(paths: &Paths, (name, version): (&str, &str)) {
    assert_eq!(
        read_component_current_version(paths, name).as_deref(),
        Some(version)
    );
}

#[test]
fn allowlist_is_complete() {
    for name in ["tesserax", "model-loader", "mentat", "exlr8enc", "realmark"] {
        assert!(is_allowed_component_name(name));
    }
    assert!(!is_allowed_component_name("unknown-bin"));
}

#[test]
fn asset_fallback_order() {
    let mut manifest = ComponentManifest {
        name: "realmark".into(),
        version: "v19".into(),
        assets: BTreeMap::new(),
    };
    for (key, suffix, digit, bin) in [
        ("any", "any", "0", "ripal.py"),
        ("darwin-arm64", "plat", "1", "realmark"),
        ("darwin-arm64-metal", "specific", "2", "realmark-metal"),
    ] {
        let url = format!("https://app.kindlingai.dev/dl/{suffix}");
        manifest
            .assets
            .insert(key.into(), raw_asset(url, digit.repeat(64), bin));
        let (selected, asset) = select_asset(&manifest, "darwin-arm64", "metal").unwrap();
        assert_eq!(selected, key, "{key}");
        assert_eq!(asset.bin, bin, "{key}");
        let fallback = select_asset(&manifest, "linux-x64", "cuda").unwrap();
        assert_eq!(fallback.0, "any", "{key}");
    }
}

#[tokio::test]
async fn installs_any_platform() {
    let (root, paths) = temp_paths("realmark-any");
    let (dst_root, dst_paths) = temp_paths("realmark-import");
    let (key, pubkey) = signing_keys(53);
    let payload = b"#!/usr/bin/env python3\nprint('ripal-v19')\n";

    let (listener, base_url, client) = portal().await;
    let spec = (COMPONENT_REALMARK, "v19");
    let path = "/dl/components/realmark/v19/any/ripal.py";
    let asset = ("any", path, "ripal.py");
    let mut routes = binary_routes(&base_url, &key, spec, asset, payload);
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

    let server = serve_routes(listener, routes);

    let target = ("darwin-arm64", "metal");
    let latest = (COMPONENT_REALMARK, "latest");
    let bin_path = install(&client, &base_url, &paths, &pubkey, latest, target).await;
    let expected_path = paths.component_version_dir(spec.0, spec.1).join("ripal.py");
    assert_eq!(bin_path, expected_path);
    assert_binary(&bin_path, payload);
    let latest = latest_installed_component_bin(&paths, COMPONENT_REALMARK);
    assert_eq!(latest, Some(expected_path));

    assert_verified(&paths, &pubkey);

    // Export from cache and import into fresh state dir offline.
    let bundle = root.join("realmark-bundle.tar.gz");
    export_cache(&paths, COMPONENT_REALMARK, &bundle, &pubkey);
    let imported = import_one(&bundle, &dst_paths, &pubkey, spec, payload);
    assert_eq!(imported.asset_key, "any");
    #[cfg(unix)]
    assert_eq!(mode_of(&imported.bin_path), 0o755);

    // Online portal export also selects "any" asset across any platform/backend.
    let portal_bundle = root.join("realmark-portal.tar.gz");
    let linux = ("linux-x64", "cuda");
    export_one(&client, &base_url, spec, linux, &portal_bundle, &pubkey).await;

    server.abort();
    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&dst_root);
}

#[tokio::test]
async fn installs_and_prunes() {
    let (root, paths) = temp_paths("happy");
    let old_dir = write_cached(&paths, "exlr8enc", "0000old", "exlr8enc", b"old");
    let (key, pubkey) = signing_keys(11);
    let payload = b"#!/bin/sh\necho ok\n";

    let (listener, base_url, client) = portal().await;
    let spec = ("exlr8enc", "abc123");
    let target = ("linux-x64", "intel");
    let asset = ("linux-x64-intel", "/bin/exlr8enc", "exlr8enc");
    let routes = binary_routes(&base_url, &key, spec, asset, payload);
    let server = serve_routes(listener, routes);
    let bin_path = install(&client, &base_url, &paths, &pubkey, spec, target).await;
    let expected = paths.component_version_dir(spec.0, spec.1).join("exlr8enc");
    assert_eq!(bin_path, expected);
    assert_binary(&bin_path, payload);
    assert!(!old_dir.exists(), "old version directory should be pruned");
    assert_current(&paths, spec);
    assert!(paths.component_lock_file("exlr8enc").is_file());

    // Verify passes on installed component.
    assert_verified(&paths, &pubkey);

    server.abort();

    // Cached fast path works even after server stops.
    let cached_path = install(&client, &base_url, &paths, &pubkey, spec, target).await;
    assert_eq!(cached_path, bin_path);

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn extracts_fallback_tarball() {
    let (root, paths) = temp_paths("platform-tar");
    let (key, pubkey) = signing_keys(31);

    let mentatd_bytes = b"#!/bin/sh\necho mentatd\n";
    let serve_bytes = b"#!/bin/sh\necho mentatd-serve\n";
    let tarball = make_tar_gz(&[
        ("mentat-0.28.0/mentatd", mentatd_bytes),
        ("mentat-0.28.0/mentatd-serve", serve_bytes),
        ("mentat-0.28.0/README.md", b"ignored"),
    ]);

    let (listener, base_url, client) = portal().await;
    let mut file_hashes = BTreeMap::new();
    file_hashes.insert("mentatd".to_string(), sha256_hex(mentatd_bytes));
    file_hashes.insert("mentatd-serve".to_string(), sha256_hex(serve_bytes));

    let spec = ("mentat", "0.28.0");
    let path = "/assets/mentat-0.28.0-linux-x64.tar.gz";
    let asset = ComponentAsset {
        format: Some("tar.gz".into()),
        files: Some(vec!["mentatd".into(), "mentatd-serve".into()]),
        file_sha256s: Some(file_hashes),
        ..raw_asset(format!("{base_url}{path}"), sha256_hex(&tarball), "mentatd")
    };
    let manifest = single_asset(spec.0, spec.1, "linux-x64", asset);
    let routes = make_signed_routes(&base_url, &key, &manifest, path, &tarball, false);
    let server = serve_routes(listener, routes);
    let target = ("linux-x64", "host");
    let bin_path = install(&client, &base_url, &paths, &pubkey, spec, target).await;
    let vdir = paths.component_version_dir(spec.0, spec.1);
    assert_eq!(bin_path, vdir.join("mentatd"));
    assert_binary(&vdir.join("mentatd"), mentatd_bytes);
    assert_binary(&vdir.join("mentatd-serve"), serve_bytes);
    assert!(!vdir.join("README.md").exists());

    assert_verified(&paths, &pubkey);

    // Tampering with extracted binary fails verification.
    fs::write(vdir.join("mentatd-serve"), b"tampered").unwrap();
    let checks_tampered = verify_components(&paths, &pubkey);
    assert!(!checks_tampered[0].ok);

    server.abort();
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn tarball_rejects_traversal() {
    let (root, paths) = temp_paths("traversal");
    let dest = paths.component_version_dir("tesserax", "0.6.12");

    // 1. Path traversal with `..` in header bytes.
    let mut raw_tar = Vec::new();
    {
        let mut header = Header::new_gnu();
        header.set_size(4);
        header.set_mode(0o755);
        // Write raw `../tesserax` into the GNU name field.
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
async fn export_import_verifies() {
    let (src_root, _) = temp_paths("export-src");
    let (dst_root, dst_paths) = temp_paths("import-dst");
    let (key, pubkey) = signing_keys(41);
    let (_, other_pubkey) = signing_keys(99);
    let payload = b"#!/bin/sh\necho tesserax-0.6.12\n";

    let (listener, base_url, client) = portal().await;
    let spec = ("tesserax", "0.6.12");
    let target = ("darwin-arm64", "metal");
    let asset = (target.0, "/assets/tesserax", "tesserax");
    let routes = binary_routes(&base_url, &key, spec, asset, payload);
    let server = serve_routes(listener, routes);
    let bundle_path = src_root.join("bundle.tar.gz");
    export_one(&client, &base_url, spec, target, &bundle_path, &pubkey).await;
    server.abort();

    // Wrong pubkey must reject import leaving destination clean.
    let err = import_components(&bundle_path, &dst_paths, &other_pubkey).unwrap_err();
    assert!(err.to_string().contains("signature"), "got: {err}");
    assert!(!has_any_installed_file(&dst_paths.components_dir()));

    // Correct pubkey succeeds completely offline.
    import_one(&bundle_path, &dst_paths, &pubkey, spec, payload);
    assert_current(&dst_paths, spec);
    let re_export = dst_root.join("re-export.tar.gz");
    export_cache(&dst_paths, "tesserax", &re_export, &pubkey);

    let _ = fs::remove_dir_all(&src_root);
    let _ = fs::remove_dir_all(&dst_root);
}

#[test]
fn missing_dll_invalidates() {
    let (root, paths) = temp_paths("missing-dll");
    let bin = crate::paths::TESSERAX_BIN;
    let dir = write_cached(&paths, COMPONENT_TESSERAX, "1.0.0", bin, b"binary");
    let meta = serde_json::json!({
        "asset_key": "windows-x64", "format": "tar.gz", "bin": bin,
        "files": { (bin): "hash", "nvrtc.dll": "hash" }
    });
    fs::write(dir.join(INSTALLED_META_FILENAME), meta.to_string()).unwrap();
    repoint_component_current(&paths, COMPONENT_TESSERAX, "1.0.0").unwrap();
    let resolve = || crate::resolve_tesserax_bin_from(&paths, None, None, None, None);
    assert_eq!(resolve(), None);
    let older = write_cached(&paths, COMPONENT_TESSERAX, "0.9.0", bin, b"older");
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
fn prune_keeps_newest() {
    let (root, paths) = temp_paths("prune");
    for ver in ["0.6.10", "0.6.11", "0.6.12"] {
        write_cached(&paths, "tesserax", ver, "tesserax", &[0; 1024]);
    }
    repoint_component_current(&paths, "tesserax", "0.6.11").unwrap();

    let report = prune_components(&paths, 1).unwrap();
    assert_eq!(report.removed.len(), 2);
    assert!(report.total_freed_bytes >= 2048);
    assert!(paths.component_version_dir("tesserax", "0.6.11").is_dir());
    assert!(!paths.component_version_dir("tesserax", "0.6.10").exists());
    assert!(!paths.component_version_dir("tesserax", "0.6.12").exists());
    assert_current(&paths, ("tesserax", "0.6.11"));

    let _ = fs::remove_dir_all(&root);
}

mod assets_test;

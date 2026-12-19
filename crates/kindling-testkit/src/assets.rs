use crate::serve_routes;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signer, SigningKey};
use flate2::{Compression, write::GzEncoder};
use kindling_components::{components::*, update::ReleaseKeyring};
use kindling_core::paths::{InstallMode, Paths};
use reqwest::Client;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use tar::{Builder, Header};
use tokio::net::TcpListener;

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

#[cfg(unix)]
pub fn mode_of(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

pub fn temp_paths(prefix: &str) -> (PathBuf, Paths) {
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

pub fn has_any_installed_file(dir: &Path) -> bool {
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

pub fn signing_keys(seed: u8) -> (SigningKey, ReleaseKeyring) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let ring = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    (key, ring)
}

pub async fn portal() -> (TcpListener, String, Client) {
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

pub fn assert_binary(path: &Path, expected: &[u8]) {
    assert_eq!(fs::read(path).unwrap(), expected, "{path:?}");
    #[cfg(unix)]
    assert_eq!(mode_of(path), 0o755, "{path:?}");
}

pub fn assert_verified(paths: &Paths, ring: &ReleaseKeyring) {
    let checks = verify_components(paths, ring);
    assert_eq!(checks.len(), 1);
    assert!(checks[0].ok, "verify failed: {:?}", checks[0]);
}

pub fn import_one(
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

pub async fn export_one(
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

pub fn binary_routes(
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

pub async fn install(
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

pub fn export_cache(paths: &Paths, name: &str, bundle: &Path, ring: &ReleaseKeyring) {
    let count = export_components_from_cache(paths, &[name.into()], bundle, ring).unwrap();
    assert_eq!(count, 1);
}

pub fn write_cached(paths: &Paths, name: &str, version: &str, bin: &str, bytes: &[u8]) -> PathBuf {
    let dir = paths.component_version_dir(name, version);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(bin), bytes).unwrap();
    dir
}

pub fn assert_current(paths: &Paths, (name, version): (&str, &str)) {
    assert_eq!(
        read_component_current_version(paths, name).as_deref(),
        Some(version)
    );
}
pub async fn assert_rejected(
    client: &Client,
    pubkey: &ReleaseKeyring,
    paths: &Paths,
    base_url: &str,
    backend: &str,
    unsupported: bool,
) {
    let err = ensure_with_config(
        client,
        base_url,
        paths,
        "exlr8enc",
        "v1",
        backend,
        "linux-x64",
        pubkey,
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.is_unsupported(),
        unsupported,
        "unexpected component error: {err}"
    );
    assert!(!has_any_installed_file(&paths.components_dir()));
}

pub async fn reject_mismatch(
    client: &Client,
    key: &SigningKey,
    pubkey: &ReleaseKeyring,
    label: &str,
    name: &str,
    version: &str,
) {
    let (root, paths) = temp_paths(label);
    let manifest = ComponentManifest {
        name: name.to_string(),
        version: version.to_string(),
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
    assert_rejected(client, pubkey, &paths, &base_url, "cuda", false).await;
    srv.abort();
    let _ = fs::remove_dir_all(&root);
}

fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(data))
}
pub fn unsafe_archives() -> [(Vec<u8>, &'static str); 2] {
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

    [(traversal_gz, "traversal"), (symlink_gz, "non-file")]
}
pub async fn stable_channel(
    key: &SigningKey,
    payload: &[u8],
) -> (String, tokio::task::JoinHandle<()>) {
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
    let mut routes =
        make_signed_routes("", key, &manifest, "/assets/exlr8enc-0.4.2", payload, false);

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

    let server = serve_routes(listener, routes);

    (base_url, server)
}
pub async fn bad_channel() -> (String, tokio::task::JoinHandle<()>) {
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
    spawn_mock_server(bad_routes).await
}
pub async fn pq_channel(seed: &[u8; 32], payload: &[u8]) -> (String, tokio::task::JoinHandle<()>) {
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
    let manifest_sig = kindling_components::update::sign_manifest_mldsa87(seed, &manifest_bytes);

    let ptr_bytes = serde_json::to_vec(&ComponentChannelPointer {
        name: COMPONENT_TESSERAX.to_string(),
        version: "0.7.0".to_string(),
    })
    .unwrap();
    let ptr_sig = kindling_components::update::sign_manifest_mldsa87(seed, &ptr_bytes);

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

    let server = serve_routes(listener, routes);

    (base_url, server)
}
pub fn mentat_routes(
    base_url: &str,
    key: &SigningKey,
    mentatd_bytes: &[u8],
    serve_bytes: &[u8],
) -> BTreeMap<String, Vec<u8>> {
    let tarball = make_tar_gz(&[
        ("mentat-0.28.0/mentatd", mentatd_bytes),
        ("mentat-0.28.0/mentatd-serve", serve_bytes),
        ("mentat-0.28.0/README.md", b"ignored"),
    ]);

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
    make_signed_routes(base_url, key, &manifest, path, &tarball, false)
}

pub async fn bad_asset(
    label: &str,
) -> (Paths, String, ReleaseKeyring, tokio::task::JoinHandle<()>) {
    let (key, ring) = signing_keys(22);
    let payload = b"binary-payload";
    let (_, paths) = temp_paths(label);
    let (listener, url, _) = portal().await;
    let (target, link, hash, path) = match label {
        "bad-sig" => (
            "linux-x64-cuda",
            "https://example.invalid/bin".into(),
            sha256_hex(payload),
            "/bin",
        ),
        "sha-mismatch" => (
            "linux-x64-cuda",
            format!("{url}/bin/exlr8enc"),
            "0".repeat(64),
            "/bin/exlr8enc",
        ),
        "missing-asset" => (
            "linux-arm64-cuda",
            "https://app.kindlingai.dev/dl/components/exlr8enc/v1/bin".into(),
            sha256_hex(payload),
            "/bin",
        ),
        _ => panic!("unknown fixture {label}"),
    };
    let asset = raw_asset(link, hash, "exlr8enc");
    let manifest = single_asset("exlr8enc", "v1", target, asset);
    let routes = make_signed_routes("", &key, &manifest, path, payload, label == "bad-sig");
    (paths, url, ring, serve_routes(listener, routes))
}

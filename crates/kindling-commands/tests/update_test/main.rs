#![cfg(unix)]

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use flate2::Compression;
use flate2::write::GzEncoder;
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use kindling_commands::update::{
    CliUpdateOutcome, LEGACY_ED25519_PUBKEY, ML_DSA_87_PUBKEY_LEN, RELEASE_MLDSA87_PUBKEYS_RAW,
    ReleaseAsset, ReleaseKeyring, ReleaseManifest, SignatureAlgorithm, apply_verified_update,
    derive_mldsa87_pubkey, release_keyring, resolve_channel, run_cli_update,
    run_update_watcher_full, semver_gt, sign_manifest_mldsa87, verify_manifest_signature,
    wait_until_idle, watch_with_origin,
};
use kindling_components::components::{
    COMPONENT_TESSERAX, ComponentAsset, ComponentChannelPointer, ComponentManifest,
    component_channel_fallback, read_component_current_version,
};
use kindling_components::{resolve_installed_tesserax_version, tesserax_version};
use kindling_core::install_origin::{HOMEBREW_UPGRADE_CMD, InstallOrigin, NPM_UPGRADE_CMD};
use kindling_core::metrics::MetricsStore;
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::proto::UpdateSpec;
use kindling_daemon::proxy::IdleTracker;
use kindling_runtime::supervisor::Supervisor;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tar::{Builder, Header};
use tokio::sync::watch;

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-update-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

fn state_with_versions(prefix: &str, versions: &[&str], current: &str) -> (PathBuf, Paths) {
    let root = temp_state_dir(prefix);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::create_dir_all(paths.versions_dir()).unwrap();

    for ver in versions {
        let vdir = paths.versions_dir().join(ver);
        fs::create_dir_all(&vdir).unwrap();
        fs::write(vdir.join("kindling"), format!("kindling-{ver}")).unwrap();
        fs::write(vdir.join("tesserax"), format!("tesserax-{ver}")).unwrap();
    }
    symlink(format!("versions/{current}"), paths.current_dir()).unwrap();
    (root, paths)
}

fn make_tarball(entries: &[(&str, &[u8])]) -> Vec<u8> {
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

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

fn sign_manifest(key: &SigningKey, manifest: &ReleaseManifest) -> (Vec<u8>, String) {
    let bytes = serde_json::to_vec_pretty(manifest).unwrap();
    let sig = key.sign(&bytes);
    let sig_b64 = format!("{}\n", STANDARD.encode(sig.to_bytes()));
    (bytes, sig_b64)
}

fn make_manifest(version: &str, platform: &str, sha256: &str) -> ReleaseManifest {
    let mut assets = BTreeMap::new();
    assets.insert(
        platform.to_string(),
        ReleaseAsset {
            url: format!(
                "https://app.kindlingai.dev/dl/{version}/kindling-{version}-{platform}.tar.gz"
            ),
            sha256: sha256.to_string(),
        },
    );
    ReleaseManifest {
        version: version.to_string(),
        tesserax_version: "0.6.7".to_string(),
        assets,
    }
}

fn sign_bytes(key: &SigningKey, payload: &[u8]) -> String {
    let sig = key.sign(payload);
    format!("{}\n", STANDARD.encode(sig.to_bytes()))
}

async fn spawn_mock_http(
    routes: BTreeMap<String, Vec<u8>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let routes = Arc::new(routes);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let routes = Arc::clone(&routes);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req: Request<hyper::body::Incoming>| {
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
                                Ok::<_, std::convert::Infallible>(resp)
                            }
                        }),
                    )
                    .await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

fn build_tesserax_routes(
    base_url: &str,
    key: &SigningKey,
    version: &str,
    platform: &str,
    backend: &str,
    binary_bytes: &[u8],
) -> BTreeMap<String, Vec<u8>> {
    let asset_path = format!("/dl/components/tesserax/{version}/tesserax-{platform}-{backend}");
    let mut assets = BTreeMap::new();
    assets.insert(
        format!("{platform}-{backend}"),
        ComponentAsset {
            url: format!("{base_url}{asset_path}"),
            sha256: sha256_hex(binary_bytes),
            bin: "tesserax".to_string(),
            format: Some("raw".to_string()),
            files: None,
            file_sha256s: None,
        },
    );
    let manifest = ComponentManifest {
        name: COMPONENT_TESSERAX.to_string(),
        version: version.to_string(),
        assets,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
    let manifest_sig = sign_bytes(key, &manifest_bytes);

    let mut routes = BTreeMap::new();
    routes.insert(
        format!("/dl/components/tesserax/{version}/manifest.json"),
        manifest_bytes,
    );
    routes.insert(
        format!("/dl/components/tesserax/{version}/manifest.json.sig"),
        manifest_sig.into_bytes(),
    );
    routes.insert(asset_path, binary_bytes.to_vec());
    routes
}

mod updates_test;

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
use kindling::components::{
    COMPONENT_TESSERAX, ComponentAsset, ComponentChannelPointer, ComponentManifest,
    read_component_current_version, resolve_component_channel_or_fallback,
};
use kindling::install_origin::{HOMEBREW_UPGRADE_CMD, InstallOrigin, NPM_UPGRADE_CMD};
use kindling::metrics::MetricsStore;
use kindling::paths::{InstallMode, Paths};
use kindling::proto::UpdateSpec;
use kindling::proxy::IdleTracker;
use kindling::supervisor::Supervisor;
use kindling::update::{
    CliUpdateOutcome, LEGACY_ED25519_PUBKEY, ML_DSA_87_PUBKEY_LEN, RELEASE_MLDSA87_PUBKEYS_RAW,
    ReleaseAsset, ReleaseKeyring, ReleaseManifest, SignatureAlgorithm, apply_verified_update,
    derive_mldsa87_pubkey, release_keyring, resolve_channel, run_cli_update,
    run_update_watcher_full, run_update_watcher_with_origin, semver_gt, sign_manifest_mldsa87,
    verify_manifest_signature, wait_until_idle,
};
use kindling::{resolve_installed_tesserax_version, tesserax_version};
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

fn setup_state_with_versions(prefix: &str, versions: &[&str], current: &str) -> (PathBuf, Paths) {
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

#[test]
fn embedded_release_keyring_is_valid() {
    assert_eq!(LEGACY_ED25519_PUBKEY.len(), 32);
    assert!(VerifyingKey::from_bytes(LEGACY_ED25519_PUBKEY).is_ok());
    assert!(!RELEASE_MLDSA87_PUBKEYS_RAW.is_empty());
    assert_eq!(RELEASE_MLDSA87_PUBKEYS_RAW.len() % ML_DSA_87_PUBKEY_LEN, 0);
    let keyring = release_keyring();
    assert_eq!(keyring.ed25519.len(), 1);
    assert_eq!(
        keyring.mldsa87.len(),
        RELEASE_MLDSA87_PUBKEYS_RAW.len() / ML_DSA_87_PUBKEY_LEN
    );
    assert_eq!(resolve_channel(None).unwrap(), "stable");
    assert_eq!(resolve_channel(Some("canary")).unwrap(), "canary");
    assert!(resolve_channel(Some("beta")).is_err());
    assert!(semver_gt("0.10.0", "0.2.0").unwrap());
    assert!(!semver_gt("0.2.0", "0.2.0").unwrap());
    assert!(!semver_gt("0.1.9", "0.2.0").unwrap());
}

#[test]
fn update_rejects_tampered_manifest_and_leaves_current_unchanged() {
    let (root, paths) = setup_state_with_versions("tampered", &["0.1.0"], "0.1.0");
    let key = SigningKey::from_bytes(&[7u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());

    let tarball = make_tarball(&[("kindling", b"new-k"), ("tesserax", b"new-t")]);
    let manifest = make_manifest("0.2.0", "linux-x64", &sha256_hex(&tarball));
    let (mut manifest_bytes, sig_b64) = sign_manifest(&key, &manifest);

    // Tamper 1 byte of the manifest after signing.
    manifest_bytes.push(b' ');

    let res = apply_verified_update(
        &paths,
        &manifest_bytes,
        &sig_b64,
        &pubkey,
        "0.2.0",
        "0.1.0",
        "linux-x64",
        &tarball,
    );
    assert!(res.is_err(), "tampered manifest must fail verification");
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.1.0")
    );
    assert!(!paths.versions_dir().join("0.2.0").exists());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn update_rejects_wrong_signature_and_wrong_key_leaving_current_unchanged() {
    let (root, paths) = setup_state_with_versions("wrong-sig", &["0.1.0"], "0.1.0");
    let trusted_key = SigningKey::from_bytes(&[11u8; 32]);
    let trusted_pub = ReleaseKeyring::from_ed25519(trusted_key.verifying_key().to_bytes());
    let attacker_key = SigningKey::from_bytes(&[22u8; 32]);

    let tarball = make_tarball(&[("kindling", b"new-k"), ("tesserax", b"new-t")]);
    let manifest = make_manifest("0.2.0", "linux-x64", &sha256_hex(&tarball));

    // 1. Valid signature from the wrong key.
    let (manifest_bytes, wrong_key_sig) = sign_manifest(&attacker_key, &manifest);
    let res_key = apply_verified_update(
        &paths,
        &manifest_bytes,
        &wrong_key_sig,
        &trusted_pub,
        "0.2.0",
        "0.1.0",
        "linux-x64",
        &tarball,
    );
    assert!(res_key.is_err(), "signature from wrong key must fail");

    // 2. Corrupted signature bytes.
    let bad_sig = STANDARD.encode([0u8; 64]);
    let res_sig = apply_verified_update(
        &paths,
        &manifest_bytes,
        &bad_sig,
        &trusted_pub,
        "0.2.0",
        "0.1.0",
        "linux-x64",
        &tarball,
    );
    assert!(res_sig.is_err(), "corrupted signature must fail");

    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.1.0")
    );
    assert!(!paths.versions_dir().join("0.2.0").exists());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn update_rejects_lower_and_equal_version_leaving_current_unchanged() {
    let (root, paths) = setup_state_with_versions("lower-ver", &["0.2.0"], "0.2.0");
    let key = SigningKey::from_bytes(&[33u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let tarball = make_tarball(&[("kindling", b"k"), ("tesserax", b"t")]);
    let sha = sha256_hex(&tarball);

    // Lower version (0.1.9 < 0.2.0).
    let m_lower = make_manifest("0.1.9", "darwin-arm64", &sha);
    let (b_lower, s_lower) = sign_manifest(&key, &m_lower);
    assert!(
        apply_verified_update(
            &paths,
            &b_lower,
            &s_lower,
            &pubkey,
            "0.1.9",
            "0.2.0",
            "darwin-arm64",
            &tarball,
        )
        .is_err()
    );

    // Equal version (0.2.0 == 0.2.0).
    let m_eq = make_manifest("0.2.0", "darwin-arm64", &sha);
    let (b_eq, s_eq) = sign_manifest(&key, &m_eq);
    assert!(
        apply_verified_update(
            &paths,
            &b_eq,
            &s_eq,
            &pubkey,
            "0.2.0",
            "0.2.0",
            "darwin-arm64",
            &tarball,
        )
        .is_err()
    );

    // Version mismatch between update directive and signed manifest.
    let m_other = make_manifest("0.3.0", "darwin-arm64", &sha);
    let (b_other, s_other) = sign_manifest(&key, &m_other);
    assert!(
        apply_verified_update(
            &paths,
            &b_other,
            &s_other,
            &pubkey,
            "0.4.0",
            "0.2.0",
            "darwin-arm64",
            &tarball,
        )
        .is_err()
    );

    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.2.0")
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn update_rejects_sha256_mismatch_leaving_current_unchanged() {
    let (root, paths) = setup_state_with_versions("sha-bad", &["0.1.0"], "0.1.0");
    let key = SigningKey::from_bytes(&[44u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());

    let good_tarball = make_tarball(&[("kindling", b"good-k"), ("tesserax", b"good-t")]);
    let manifest = make_manifest("0.2.0", "linux-arm64", &sha256_hex(&good_tarball));
    let (manifest_bytes, sig_b64) = sign_manifest(&key, &manifest);

    let mut bad_tarball = good_tarball;
    bad_tarball[0] ^= 0xff;

    let res = apply_verified_update(
        &paths,
        &manifest_bytes,
        &sig_b64,
        &pubkey,
        "0.2.0",
        "0.1.0",
        "linux-arm64",
        &bad_tarball,
    );
    assert!(res.is_err(), "sha256 mismatch must fail");
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.1.0")
    );
    assert!(!paths.versions_dir().join("0.2.0").exists());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn update_happy_path_unpacks_repoints_current_keeps_previous_and_prunes_older() {
    let (root, paths) = setup_state_with_versions("happy", &["0.0.8", "0.0.9", "0.1.0"], "0.1.0");
    let key = SigningKey::from_bytes(&[55u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());

    let tarball = make_tarball(&[
        ("kindling", b"#!/bin/sh\necho kindling-0.2.0\n"),
        ("tesserax", b"#!/bin/sh\necho tesserax-0.6.7\n"),
    ]);
    let manifest = make_manifest("0.2.0", "darwin-arm64", &sha256_hex(&tarball));
    let (manifest_bytes, sig_b64) = sign_manifest(&key, &manifest);

    let applied = apply_verified_update(
        &paths,
        &manifest_bytes,
        &sig_b64,
        &pubkey,
        "0.2.0",
        "0.1.0",
        "darwin-arm64",
        &tarball,
    )
    .expect("valid signed update must succeed");
    assert_eq!(applied.version, "0.2.0");

    // `current` symlink now atomically points to `versions/0.2.0`.
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.2.0")
    );

    let new_k = paths.versions_dir().join("0.2.0/kindling");
    let new_t = paths.versions_dir().join("0.2.0/tesserax");
    assert_eq!(
        fs::read(&new_k).unwrap(),
        b"#!/bin/sh\necho kindling-0.2.0\n"
    );
    assert_eq!(
        fs::read(&new_t).unwrap(),
        b"#!/bin/sh\necho tesserax-0.6.7\n"
    );
    assert_ne!(
        fs::metadata(&new_k).unwrap().permissions().mode() & 0o111,
        0
    );
    assert_ne!(
        fs::metadata(&new_t).unwrap().permissions().mode() & 0o111,
        0
    );

    // Previous version (0.1.0) kept; older versions (0.0.8, 0.0.9) pruned!
    assert!(paths.versions_dir().join("0.1.0").exists());
    assert!(!paths.versions_dir().join("0.0.9").exists());
    assert!(!paths.versions_dir().join("0.0.8").exists());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn update_accepts_slim_kindling_only_tarball_and_rejects_archive_missing_kindling() {
    let (root, paths) = setup_state_with_versions("slim-unpack", &["0.1.0"], "0.1.0");
    let key = SigningKey::from_bytes(&[66u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());

    // 1. Archive missing `kindling` (only `tesserax`) must be rejected.
    let no_kindling = make_tarball(&[("tesserax", b"only-tesserax")]);
    let manifest_bad = make_manifest("0.2.0", "linux-x64", &sha256_hex(&no_kindling));
    let (manifest_bad_bytes, sig_bad) = sign_manifest(&key, &manifest_bad);
    let res_bad = apply_verified_update(
        &paths,
        &manifest_bad_bytes,
        &sig_bad,
        &pubkey,
        "0.2.0",
        "0.1.0",
        "linux-x64",
        &no_kindling,
    );
    assert!(res_bad.is_err(), "archive missing kindling must fail");
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.1.0")
    );
    assert!(!paths.versions_dir().join("0.2.0").exists());

    // 2. Slim archive containing only `kindling` succeeds cleanly.
    let slim_tarball = make_tarball(&[("kindling", b"#!/bin/sh\necho kindling-0.3.0\n")]);
    let manifest_slim = make_manifest("0.3.0", "linux-x64", &sha256_hex(&slim_tarball));
    let (manifest_slim_bytes, sig_slim) = sign_manifest(&key, &manifest_slim);
    let applied = apply_verified_update(
        &paths,
        &manifest_slim_bytes,
        &sig_slim,
        &pubkey,
        "0.3.0",
        "0.1.0",
        "linux-x64",
        &slim_tarball,
    )
    .expect("slim kindling-only tarball must succeed");
    assert_eq!(applied.version, "0.3.0");
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.3.0")
    );
    assert_eq!(
        fs::read(paths.versions_dir().join("0.3.0/kindling")).unwrap(),
        b"#!/bin/sh\necho kindling-0.3.0\n"
    );
    assert!(!paths.versions_dir().join("0.3.0/tesserax").exists());

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn cli_update_prints_package_manager_commands_without_mutating_symlinks() {
    let (root, paths) = setup_state_with_versions("origin-update", &["0.2.0"], "0.2.0");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(200))
        .build()
        .unwrap();

    let brew_outcome = run_cli_update(
        &client,
        "http://127.0.0.1:9",
        &paths,
        InstallOrigin::Homebrew,
        Some("stable"),
        false,
        release_keyring(),
        "0.2.0",
        "darwin-arm64",
    )
    .await
    .unwrap();
    assert_eq!(
        brew_outcome,
        CliUpdateOutcome::PackageManager {
            origin: InstallOrigin::Homebrew,
            upgrade_command: HOMEBREW_UPGRADE_CMD,
            current_version: "0.2.0".to_string(),
            latest_version: None,
        }
    );

    let npm_outcome = run_cli_update(
        &client,
        "http://127.0.0.1:9",
        &paths,
        InstallOrigin::Npm,
        Some("stable"),
        false,
        release_keyring(),
        "0.2.0",
        "linux-x64",
    )
    .await
    .unwrap();
    assert_eq!(
        npm_outcome,
        CliUpdateOutcome::PackageManager {
            origin: InstallOrigin::Npm,
            upgrade_command: NPM_UPGRADE_CMD,
            current_version: "0.2.0".to_string(),
            latest_version: None,
        }
    );

    // Current symlink was never modified.
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.2.0")
    );

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn update_watcher_skips_binary_replace_for_homebrew_and_npm() {
    let (root, paths) = setup_state_with_versions("watcher-brew", &["0.2.0"], "0.2.0");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let metrics = MetricsStore::new();
    let supervisor = Supervisor::new(
        paths.clone(),
        paths.tesserax_bin(),
        "0.6.11".to_string(),
        true,
        0,
        false,
        metrics,
    );
    let idle = IdleTracker::new();
    let (_update_tx, update_rx) = watch::channel(Some(UpdateSpec {
        version: "0.3.0".to_string(),
        now: true,
        channel: Some("stable".to_string()),
        tesserax_version: None,
    }));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let watcher = tokio::spawn(run_update_watcher_with_origin(
        client,
        "http://127.0.0.1:9".to_string(),
        paths.clone(),
        InstallOrigin::Homebrew,
        Arc::clone(&supervisor),
        idle,
        release_keyring().clone(),
        "0.2.0".to_string(),
        Duration::from_millis(10),
        Duration::from_millis(5),
        update_rx,
        shutdown_tx.clone(),
        shutdown_rx.clone(),
    ));

    tokio::time::sleep(Duration::from_millis(50)).await;
    // Watcher must NOT have triggered shutdown or mutated current symlink.
    assert!(!*shutdown_rx.borrow());
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.2.0")
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), watcher)
        .await
        .expect("watcher should exit promptly on shutdown");

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn update_idle_wait_tracks_in_flight_and_wakes_on_now_override() {
    let idle = IdleTracker::new();
    let (update_tx, mut update_rx) = watch::channel(Some(UpdateSpec {
        version: "0.2.0".to_string(),
        now: false,
        channel: Some("stable".to_string()),
        tesserax_version: None,
    }));
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // Hold an active in-flight guard; idle duration must stay zero.
    let guard = idle.begin();
    assert_eq!(idle.in_flight(), 1);
    assert_eq!(idle.idle_duration(), Duration::ZERO);

    // Dropping the guard starts the idle timer; wait_until_idle completes after the window.
    let release_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        drop(guard);
    });

    let start = Instant::now();
    let ready = wait_until_idle(
        &idle,
        Duration::from_millis(80),
        Duration::from_millis(20),
        &mut update_rx,
        &mut shutdown_rx,
    )
    .await;
    let _ = release_task.await;
    assert!(ready);
    assert!(
        start.elapsed() >= Duration::from_millis(120),
        "expected wait_until_idle to wait past active request + idle window, elapsed {:?}",
        start.elapsed()
    );

    // Upgrading the directive to `now: true` interrupts a long idle wait immediately.
    let _busy = idle.begin();
    let mut update_rx2 = update_tx.subscribe();
    let wake_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let _ = update_tx.send(Some(UpdateSpec {
            version: "0.2.0".to_string(),
            now: true,
            channel: Some("stable".to_string()),
            tesserax_version: None,
        }));
    });
    let t0 = Instant::now();
    let ready2 = wait_until_idle(
        &idle,
        Duration::from_secs(600),
        Duration::from_secs(5),
        &mut update_rx2,
        &mut shutdown_rx,
    )
    .await;
    let _ = wake_task.await;
    assert!(!ready2, "directive change should interrupt long idle wait");
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert!(update_rx2.borrow().as_ref().is_some_and(|u| u.now));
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

#[tokio::test]
async fn update_watcher_updates_tesserax_component_for_homebrew_and_npm() {
    let key = SigningKey::from_bytes(&[91u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let fake_bin = b"#!/bin/sh\necho tesserax-0.7.0\n";

    // Spin up a server whose routes reference its own bound address.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let routes = Arc::new(build_tesserax_routes(
        &base_url,
        &key,
        "0.7.0",
        "darwin-arm64",
        "metal",
        fake_bin,
    ));
    let server = tokio::spawn(async move {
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

    for (label, origin) in [
        ("tesserax-brew", InstallOrigin::Homebrew),
        ("tesserax-npm", InstallOrigin::Npm),
    ] {
        let (root, paths) = setup_state_with_versions(label, &["0.2.0"], "0.2.0");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let metrics = MetricsStore::new();
        let supervisor = Supervisor::new(
            paths.clone(),
            paths.tesserax_bin(),
            "0.6.11".to_string(),
            true,
            0,
            false,
            metrics,
        );
        let idle = IdleTracker::new();
        let (_update_tx, update_rx) = watch::channel(Some(UpdateSpec {
            version: "0.3.0".to_string(),
            now: true,
            channel: Some("stable".to_string()),
            tesserax_version: Some("0.7.0".to_string()),
        }));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let watcher = tokio::spawn(run_update_watcher_full(
            client,
            base_url.clone(),
            paths.clone(),
            origin,
            "metal".to_string(),
            "0.6.11".to_string(),
            Some("darwin-arm64".to_string()),
            Arc::clone(&supervisor),
            idle,
            pubkey.clone(),
            "0.2.0".to_string(),
            Duration::from_millis(10),
            Duration::from_millis(5),
            update_rx,
            shutdown_tx,
            shutdown_rx.clone(),
        ));

        tokio::time::timeout(Duration::from_secs(5), async {
            while !*shutdown_rx.borrow() {
                shutdown_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("tesserax component update should trigger clean restart");
        watcher.await.unwrap();

        // Daemon binary symlink untouched for Homebrew/npm, while tesserax component updated to 0.7.0.
        assert_eq!(
            fs::read_link(paths.current_dir()).unwrap(),
            PathBuf::from("versions/0.2.0")
        );
        assert_eq!(
            read_component_current_version(&paths, COMPONENT_TESSERAX).as_deref(),
            Some("0.7.0")
        );
        assert_eq!(resolve_installed_tesserax_version(&paths, None), "0.7.0");
        assert_eq!(
            fs::read(
                paths
                    .component_current_link(COMPONENT_TESSERAX)
                    .join("tesserax")
            )
            .unwrap(),
            fake_bin
        );

        let _ = fs::remove_dir_all(&root);
    }

    server.abort();
}

#[tokio::test]
async fn update_watcher_updates_tesserax_when_daemon_up_to_date_and_waits_for_idle() {
    let key = SigningKey::from_bytes(&[92u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let fake_bin = b"#!/bin/sh\necho tesserax-0.7.0\n";

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let routes = Arc::new(build_tesserax_routes(
        &base_url,
        &key,
        "0.7.0",
        "linux-x64",
        "cuda",
        fake_bin,
    ));
    let server = tokio::spawn(async move {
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

    let (root, paths) = setup_state_with_versions("tesserax-self", &["0.2.0"], "0.2.0");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let metrics = MetricsStore::new();
    let supervisor = Supervisor::new(
        paths.clone(),
        paths.tesserax_bin(),
        "0.6.11".to_string(),
        true,
        0,
        false,
        metrics,
    );
    let idle = IdleTracker::new();
    let busy_guard = idle.begin();

    let (_update_tx, update_rx) = watch::channel(Some(UpdateSpec {
        version: "0.2.0".to_string(),
        now: false,
        channel: Some("stable".to_string()),
        tesserax_version: Some("0.7.0".to_string()),
    }));
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let watcher = tokio::spawn(run_update_watcher_full(
        client,
        base_url.clone(),
        paths.clone(),
        InstallOrigin::SelfManaged,
        "cuda".to_string(),
        "0.6.11".to_string(),
        Some("linux-x64".to_string()),
        Arc::clone(&supervisor),
        idle,
        pubkey,
        "0.2.0".to_string(),
        Duration::from_millis(60),
        Duration::from_millis(15),
        update_rx,
        shutdown_tx,
        shutdown_rx.clone(),
    ));

    // Wait briefly: tesserax downloads while active request is in flight, but restart waits until idle.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !*shutdown_rx.borrow(),
        "must not restart while request is in flight"
    );

    drop(busy_guard);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !*shutdown_rx.borrow() {
            shutdown_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("should restart once idle window elapses");
    watcher.await.unwrap();

    assert_eq!(
        read_component_current_version(&paths, COMPONENT_TESSERAX).as_deref(),
        Some("0.7.0")
    );
    let _ = fs::remove_dir_all(&root);
    server.abort();
}

#[tokio::test]
async fn standalone_tesserax_channel_resolution_and_offline_fallback() {
    let key = SigningKey::from_bytes(&[93u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());

    let stable_ptr = serde_json::to_vec(&ComponentChannelPointer {
        name: COMPONENT_TESSERAX.to_string(),
        version: "0.7.0".to_string(),
    })
    .unwrap();
    let stable_sig = sign_bytes(&key, &stable_ptr);

    let mut routes = BTreeMap::new();
    routes.insert(
        "/dl/components/tesserax/stable.json".to_string(),
        stable_ptr,
    );
    routes.insert(
        "/dl/components/tesserax/stable.json.sig".to_string(),
        stable_sig.into_bytes(),
    );

    let (base_url, server) = spawn_mock_http(routes).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();

    // Online stable channel resolves to 0.7.0.
    let resolved = resolve_component_channel_or_fallback(
        &client,
        &base_url,
        COMPONENT_TESSERAX,
        "stable",
        tesserax_version(),
        &pubkey,
    )
    .await;
    assert_eq!(resolved, "0.7.0");

    // Absent canary channel falls back to stable.json (0.7.0).
    let canary_fallback = resolve_component_channel_or_fallback(
        &client,
        &base_url,
        COMPONENT_TESSERAX,
        "canary",
        tesserax_version(),
        &pubkey,
    )
    .await;
    assert_eq!(canary_fallback, "0.7.0");

    // Unreachable/offline server falls back to compiled-in tesserax_version().
    let offline = resolve_component_channel_or_fallback(
        &client,
        "http://127.0.0.1:9",
        COMPONENT_TESSERAX,
        "stable",
        tesserax_version(),
        &pubkey,
    )
    .await;
    assert_eq!(offline, tesserax_version());

    server.abort();
}

#[test]
fn mldsa87_update_cutover_bridge_and_key_rotation() {
    let (root, paths) = setup_state_with_versions("mldsa87", &["0.3.3"], "0.3.3");
    let ed_key = SigningKey::from_bytes(&[10u8; 32]);
    let seed1 = [0x11u8; 32];
    let seed2 = [0x22u8; 32];
    let attacker_seed = [0x99u8; 32];

    let pub1 = derive_mldsa87_pubkey(&seed1);
    let pub2 = derive_mldsa87_pubkey(&seed2);

    // Bridge keyring trusts both legacy Ed25519 and rotated ML-DSA-87 keys.
    let bridge_keyring = ReleaseKeyring {
        mldsa87: vec![pub1.clone(), pub2],
        ed25519: vec![ed_key.verifying_key().to_bytes()],
    };

    let tarball = make_tarball(&[("kindling", b"#!/bin/sh\necho kindling-0.4.0\n")]);
    let manifest = make_manifest("0.4.0", "linux-x64", &sha256_hex(&tarball));
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();

    // 1. Legacy Ed25519 signature still verifies on the bridge keyring.
    let (ed_bytes, ed_sig) = sign_manifest(&ed_key, &manifest);
    assert_eq!(
        verify_manifest_signature(&ed_bytes, &ed_sig, &bridge_keyring).unwrap(),
        SignatureAlgorithm::Ed25519
    );

    // 2. ML-DSA-87 signature from key #1 verifies and applies update.
    let sig1 = sign_manifest_mldsa87(&seed1, &manifest_bytes);
    assert_eq!(
        verify_manifest_signature(&manifest_bytes, &sig1, &bridge_keyring).unwrap(),
        SignatureAlgorithm::MlDsa87
    );

    // 3. ML-DSA-87 signature from rotated key #2 also verifies on the same keyring.
    let sig2 = sign_manifest_mldsa87(&seed2, &manifest_bytes);
    assert_eq!(
        verify_manifest_signature(&manifest_bytes, &sig2, &bridge_keyring).unwrap(),
        SignatureAlgorithm::MlDsa87
    );

    // 4. Untrusted ML-DSA-87 key and tampered manifest bytes must fail closed.
    let bad_sig = sign_manifest_mldsa87(&attacker_seed, &manifest_bytes);
    assert!(verify_manifest_signature(&manifest_bytes, &bad_sig, &bridge_keyring).is_err());

    let mut tampered = manifest_bytes.clone();
    tampered.push(b' ');
    assert!(verify_manifest_signature(&tampered, &sig1, &bridge_keyring).is_err());

    // 5. Post-cutover ML-DSA-87-only keyring rejects legacy Ed25519 signatures.
    let pqc_only = ReleaseKeyring::from_mldsa87(vec![pub1]);
    assert!(verify_manifest_signature(&ed_bytes, &ed_sig, &pqc_only).is_err());

    // 6. Full apply_verified_update succeeds with ML-DSA-87 signature.
    let applied = apply_verified_update(
        &paths,
        &manifest_bytes,
        &sig1,
        &pqc_only,
        "0.4.0",
        "0.3.3",
        "linux-x64",
        &tarball,
    )
    .expect("ML-DSA-87 signed update must succeed");
    assert_eq!(applied.version, "0.4.0");
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.4.0")
    );

    let _ = fs::remove_dir_all(&root);
}

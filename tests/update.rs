use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use flate2::Compression;
use flate2::write::GzEncoder;
use kindling::paths::{InstallMode, Paths};
use kindling::proto::UpdateSpec;
use kindling::proxy::IdleTracker;
use kindling::update::{
    RELEASE_PUBKEY, ReleaseAsset, ReleaseManifest, apply_verified_update, resolve_channel,
    semver_gt, wait_until_idle,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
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
fn embedded_release_pubkey_is_valid_ed25519() {
    assert_eq!(RELEASE_PUBKEY.len(), 32);
    assert!(VerifyingKey::from_bytes(RELEASE_PUBKEY).is_ok());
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
    let pubkey = key.verifying_key().to_bytes();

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
    let trusted_pub = trusted_key.verifying_key().to_bytes();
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
    let pubkey = key.verifying_key().to_bytes();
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
    let pubkey = key.verifying_key().to_bytes();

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
    let pubkey = key.verifying_key().to_bytes();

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
fn update_rejects_archive_missing_tesserax_leaving_current_unchanged() {
    let (root, paths) = setup_state_with_versions("missing-bin", &["0.1.0"], "0.1.0");
    let key = SigningKey::from_bytes(&[66u8; 32]);
    let pubkey = key.verifying_key().to_bytes();

    let tarball = make_tarball(&[("kindling", b"only-kindling")]);
    let manifest = make_manifest("0.2.0", "linux-x64", &sha256_hex(&tarball));
    let (manifest_bytes, sig_b64) = sign_manifest(&key, &manifest);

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
    assert!(res.is_err());
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions/0.1.0")
    );
    assert!(!paths.versions_dir().join("0.2.0").exists());

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn update_idle_wait_tracks_in_flight_and_wakes_on_now_override() {
    let idle = IdleTracker::new();
    let (update_tx, mut update_rx) = watch::channel(Some(UpdateSpec {
        version: "0.2.0".to_string(),
        now: false,
        channel: Some("stable".to_string()),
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

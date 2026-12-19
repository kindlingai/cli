use super::*;

#[test]
fn release_keyring_valid() {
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
fn rejects_tampered_manifest() {
    let mut p = Package::linux("tampered", 7);
    p.manifest.push(b' ');
    assert!(p.apply("0.2.0").is_err());
    p.unchanged();
}

#[test]
fn rejects_wrong_signature() {
    let mut p = Package::linux("wrong-sig", 11);
    p.sign(22, "0.2.0");
    assert!(p.apply("0.2.0").is_err());
    p.signature = STANDARD.encode([0u8; 64]);
    assert!(p.apply("0.2.0").is_err());
    p.unchanged();
}

#[test]
fn rejects_old_version() {
    let files: &[(&str, &[u8])] = &[("kindling", b"k"), ("tesserax", b"t")];
    let mut p = Package::new("lower-ver", 33, &["0.2.0"], "0.1.9", "darwin-arm64", files);
    for (signed, want) in [("0.1.9", "0.1.9"), ("0.2.0", "0.2.0"), ("0.3.0", "0.4.0")] {
        p.sign(33, signed);
        assert!(p.apply(want).is_err(), "{signed} -> {want}");
    }
    current_link(&p.paths, "0.2.0");
}

#[test]
fn rejects_sha256_mismatch() {
    let files: &[(&str, &[u8])] = &[("kindling", b"good-k"), ("tesserax", b"good-t")];
    let mut p = Package::new("sha-bad", 44, &["0.1.0"], "0.2.0", "linux-arm64", files);
    p.tar[0] ^= 0xff;
    assert!(p.apply("0.2.0").is_err());
    p.unchanged();
}

#[test]
fn update_repoints_current() {
    let files: &[(&str, &[u8])] = &[
        ("kindling", b"#!/bin/sh\necho kindling-0.2.0\n"),
        ("tesserax", b"#!/bin/sh\necho tesserax-0.6.7\n"),
    ];
    let old = ["0.0.8", "0.0.9", "0.1.0"];
    let p = Package::new("happy", 55, &old, "0.2.0", "darwin-arm64", files);
    assert_eq!(p.apply("0.2.0").unwrap().version, "0.2.0");
    current_link(&p.paths, "0.2.0");
    let dir = p.paths.versions_dir();
    for (name, data) in files {
        let bin = dir.join("0.2.0").join(name);
        assert_eq!(fs::read(&bin).unwrap(), *data);
        assert_ne!(fs::metadata(bin).unwrap().permissions().mode() & 0o111, 0);
    }
    for ver in old {
        assert_eq!(dir.join(ver).exists(), ver == "0.1.0");
    }
}

#[test]
fn requires_kindling_binary() {
    let files: &[(&str, &[u8])] = &[("tesserax", b"only-tesserax")];
    let mut p = Package::new("slim-unpack", 66, &["0.1.0"], "0.2.0", "linux-x64", files);
    assert!(p.apply("0.2.0").is_err());
    p.unchanged();
    let bin = b"#!/bin/sh\necho kindling-0.3.0\n";
    p.tar = make_tarball(&[("kindling", bin)]);
    p.sign(66, "0.3.0");
    assert_eq!(p.apply("0.3.0").unwrap().version, "0.3.0");
    current_link(&p.paths, "0.3.0");
    let dir = p.paths.versions_dir().join("0.3.0");
    assert_eq!(fs::read(dir.join("kindling")).unwrap(), bin);
    assert!(!dir.join("tesserax").exists());
}

#[tokio::test]
async fn prints_without_mutating() {
    let (root, paths) = state_with_versions("origin-update", &["0.2.0"], "0.2.0");
    for (origin, platform, upgrade_command) in [
        (
            InstallOrigin::Homebrew,
            "darwin-arm64",
            HOMEBREW_UPGRADE_CMD,
        ),
        (InstallOrigin::Npm, "linux-x64", NPM_UPGRADE_CMD),
    ] {
        let outcome = package_update(&paths, origin, platform).await;
        let expected = CliUpdateOutcome::PackageManager {
            origin,
            upgrade_command,
            current_version: "0.2.0".into(),
            latest_version: None,
        };
        assert_eq!(outcome, expected);
    }
    current_link(&paths, "0.2.0");
    let _ = fs::remove_dir_all(root);
}

#[tokio::test]
async fn watcher_skips_replace() {
    let (root, paths) = state_with_versions("watcher-brew", &["0.2.0"], "0.2.0");
    let (_updates, tx, rx, task) = brew_watcher(&paths);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!*rx.borrow());
    current_link(&paths, "0.2.0");
    let _ = tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap();
    let _ = fs::remove_dir_all(root);
}
#[tokio::test]
async fn idle_wait_wakes() {
    let idle = IdleTracker::new();
    let (update_tx, mut update_rx) = watch::channel(directive(false));
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let guard = idle.begin();
    assert_eq!(idle.in_flight(), 1);
    assert_eq!(idle.idle_duration(), Duration::ZERO);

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

    let _busy = idle.begin();
    let mut update_rx2 = update_tx.subscribe();
    let wake_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let _ = update_tx.send(directive(true));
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

#[tokio::test]
async fn updates_managed_tesserax() {
    let target = ("darwin-arm64", "metal");
    let (url, ring, server) = engine_server(91, target).await;
    for (label, origin) in [
        ("tesserax-brew", InstallOrigin::Homebrew),
        ("tesserax-npm", InstallOrigin::Npm),
    ] {
        let (root, p) = state_with_versions(label, &["0.2.0"], "0.2.0");
        watch_tesserax(
            &p,
            &url,
            ring.clone(),
            origin,
            target,
            ("0.3.0", true),
            (10, 5),
        )
        .await;
        current_link(&p, "0.2.0");
        let current = read_component_current_version(&p, COMPONENT_TESSERAX);
        assert_eq!(current.as_deref(), Some("0.7.0"));
        assert_eq!(resolve_installed_tesserax_version(&p, None), "0.7.0");
        let link = p.component_current_link(COMPONENT_TESSERAX);
        assert_eq!(fs::read(link.join("tesserax")).unwrap(), FAKE_BIN);
        let _ = fs::remove_dir_all(root);
    }
    server.abort();
}

#[tokio::test]
async fn tesserax_waits_idle() {
    let target = ("linux-x64", "cuda");
    let (url, ring, server) = engine_server(92, target).await;
    let (root, p) = state_with_versions("tesserax-self", &["0.2.0"], "0.2.0");
    let origin = InstallOrigin::SelfManaged;
    watch_tesserax(&p, &url, ring, origin, target, ("0.2.0", false), (60, 15)).await;
    let current = read_component_current_version(&p, COMPONENT_TESSERAX);
    assert_eq!(current.as_deref(), Some("0.7.0"));
    let _ = fs::remove_dir_all(root);
    server.abort();
}

#[tokio::test]
async fn channel_offline_fallback() {
    let (base, ring, server) = stable_server().await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();

    let fallback = tesserax_version();
    for (url, channel, want) in [
        (base.as_str(), "stable", "0.7.0"),
        (&base, "canary", "0.7.0"),
        ("http://127.0.0.1:9", "stable", fallback),
    ] {
        let v =
            component_channel_fallback(&client, url, COMPONENT_TESSERAX, channel, fallback, &ring)
                .await;
        assert_eq!(v, want);
    }
    server.abort();
}
#[test]
fn mldsa87_key_rotation() {
    let (root, paths) = state_with_versions("mldsa87", &["0.3.3"], "0.3.3");
    let ed_key = SigningKey::from_bytes(&[10u8; 32]);
    let seed1 = [0x11u8; 32];
    let seed2 = [0x22u8; 32];
    let attacker_seed = [0x99u8; 32];

    let pub1 = derive_mldsa87_pubkey(&seed1);
    let pub2 = derive_mldsa87_pubkey(&seed2);

    let bridge_keyring = ReleaseKeyring {
        mldsa87: vec![pub1.clone(), pub2],
        ed25519: vec![ed_key.verifying_key().to_bytes()],
    };

    let tarball = make_tarball(&[("kindling", b"#!/bin/sh\necho kindling-0.4.0\n")]);
    let manifest = make_manifest("0.4.0", "linux-x64", &sha256_hex(&tarball));
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();

    let (ed_bytes, ed_sig) = sign_manifest(&ed_key, &manifest);
    assert_eq!(
        verify_manifest_signature(&ed_bytes, &ed_sig, &bridge_keyring).unwrap(),
        SignatureAlgorithm::Ed25519
    );

    let sig1 = sign_manifest_mldsa87(&seed1, &manifest_bytes);
    assert_eq!(
        verify_manifest_signature(&manifest_bytes, &sig1, &bridge_keyring).unwrap(),
        SignatureAlgorithm::MlDsa87
    );

    let sig2 = sign_manifest_mldsa87(&seed2, &manifest_bytes);
    assert_eq!(
        verify_manifest_signature(&manifest_bytes, &sig2, &bridge_keyring).unwrap(),
        SignatureAlgorithm::MlDsa87
    );

    let bad_sig = sign_manifest_mldsa87(&attacker_seed, &manifest_bytes);
    assert!(verify_manifest_signature(&manifest_bytes, &bad_sig, &bridge_keyring).is_err());

    let mut tampered = manifest_bytes.clone();
    tampered.push(b' ');
    assert!(verify_manifest_signature(&tampered, &sig1, &bridge_keyring).is_err());

    let pqc_only = ReleaseKeyring::from_mldsa87(vec![pub1]);
    assert!(verify_manifest_signature(&ed_bytes, &ed_sig, &pqc_only).is_err());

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
    current_link(&paths, "0.4.0");
    let _ = fs::remove_dir_all(root);
}

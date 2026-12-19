use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::Signer;
use kindling_components::{
    components::*,
    update::{ReleaseKeyring, derive_mldsa87_pubkey},
};
use kindling_testkit::{assets::*, serve_routes};
use reqwest::Client;
use std::fs;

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
    let (listener, base_url, client) = portal().await;
    let spec = ("mentat", "0.28.0");
    let routes = mentat_routes(&base_url, &key, mentatd_bytes, serve_bytes);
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

#[tokio::test]
async fn bad_assets_rejected() {
    let client = Client::builder().no_proxy().build().unwrap();
    for (label, backend, unsupported) in [
        ("bad-sig", "cuda", false),
        ("sha-mismatch", "cuda", false),
        ("missing-asset", "rocm", true),
    ] {
        let (paths, url, ring, server) = bad_asset(label).await;
        assert_rejected(&client, &ring, &paths, &url, backend, unsupported).await;
        server.abort();
        let _ = fs::remove_dir_all(paths.root());
    }
    let (key, ring) = signing_keys(22);
    for (label, name, ver) in [
        ("name-mismatch", "model-loader", "v1"),
        ("version-mismatch", "exlr8enc", "v2"),
    ] {
        reject_mismatch(&client, &key, &ring, label, name, ver).await;
    }
}

#[tokio::test]
async fn latest_falls_back() {
    let (root, paths) = temp_paths("latest-channel");
    let (key, ring) = signing_keys(43);
    let payload = b"#!/bin/sh\necho exlr8enc-v0.4.2\n";
    let (url, server) = stable_channel(&key, payload).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let latest = |url| {
        ensure_with_config(
            &client,
            url,
            &paths,
            "exlr8enc",
            "latest",
            "cuda",
            "linux-x64",
            &ring,
        )
    };
    let bin = latest(&url).await.unwrap();
    assert_eq!(
        bin,
        paths
            .component_version_dir("exlr8enc", "0.4.2")
            .join("exlr8enc")
    );
    assert_eq!(fs::read(&bin).unwrap(), payload);
    assert_current(&paths, ("exlr8enc", "0.4.2"));
    server.abort();
    assert_eq!(latest(&url).await.unwrap(), bin);
    let (bad, srv) = bad_channel().await;
    let err = latest(&bad).await.unwrap_err();
    assert!(matches!(err, ComponentError::Invalid(_)), "got {err}");
    srv.abort();
    let _ = fs::remove_dir_all(root);
}

#[tokio::test]
async fn accepts_mldsa87_signatures() {
    let (root, paths) = temp_paths("mldsa87-comp");
    let seed = [0x5Au8; 32];
    let ring = ReleaseKeyring::from_mldsa87(vec![derive_mldsa87_pubkey(&seed)]);
    let payload = b"#!/bin/sh\necho pq-component\n";
    let (url, server) = pq_channel(&seed, payload).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let bin = install(
        &client,
        &url,
        &paths,
        &ring,
        (COMPONENT_TESSERAX, "latest"),
        ("linux-x64", "cuda"),
    )
    .await;
    assert_eq!(fs::read(bin).unwrap(), payload);
    let checks = verify_components(&paths, &ring);
    assert_eq!(checks.len(), 1);
    assert!(checks[0].ok);
    assert!(checks[0].message.contains("ml-dsa-87"));
    server.abort();
    let _ = fs::remove_dir_all(root);
}

use ed25519_dalek::SigningKey;
use kindling_core::paths::Paths;
use std::path::Path;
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

pub fn export_cache(paths: &Paths, name: &str, bundle: &Path, ring: &ReleaseKeyring) {
    let count = export_components_from_cache(paths, &[name.into()], bundle, ring).unwrap();
    assert_eq!(count, 1);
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

use std::collections::BTreeMap;

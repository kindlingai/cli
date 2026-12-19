use super::*;

async fn assert_rejected(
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

async fn reject_mismatch(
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

#[tokio::test]
async fn bad_assets_rejected() {
    let key = SigningKey::from_bytes(&[22u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let payload = b"binary-payload";
    let client = Client::builder().no_proxy().build().unwrap();

    // 1. Bad signature
    {
        let (root, paths) = temp_paths("bad-sig");
        let manifest = single_asset(
            "exlr8enc",
            "v1",
            "linux-x64-cuda",
            raw_asset(
                "https://example.invalid/bin".to_string(),
                sha256_hex(payload),
                "exlr8enc",
            ),
        );
        let routes = make_signed_routes("", &key, &manifest, "/bin", payload, true);
        let (base_url, srv) = spawn_mock_server(routes).await;
        assert_rejected(&client, &pubkey, &paths, &base_url, "cuda", false).await;
        srv.abort();
        let _ = fs::remove_dir_all(&root);
    }

    reject_mismatch(
        &client,
        &key,
        &pubkey,
        "name-mismatch",
        "model-loader",
        "v1",
    )
    .await;
    reject_mismatch(&client, &key, &pubkey, "version-mismatch", "exlr8enc", "v2").await;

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
        let routes =
            make_signed_routes(&base_url, &key, &manifest, "/bin/exlr8enc", payload, false);
        let srv = serve_routes(listener, routes);

        assert_rejected(&client, &pubkey, &paths, &base_url, "cuda", false).await;
        srv.abort();
        let _ = fs::remove_dir_all(&root);
    }

    // 5. Missing platform-backend and platform asset => ComponentError::Unsupported
    {
        let (root, paths) = temp_paths("missing-asset");
        let manifest = single_asset(
            "exlr8enc",
            "v1",
            "linux-arm64-cuda",
            raw_asset(
                "https://app.kindlingai.dev/dl/components/exlr8enc/v1/bin".to_string(),
                sha256_hex(payload),
                "exlr8enc",
            ),
        );
        let routes = make_signed_routes("", &key, &manifest, "/bin", payload, false);
        let (base_url, srv) = spawn_mock_server(routes).await;
        assert_rejected(&client, &pubkey, &paths, &base_url, "rocm", true).await;
        srv.abort();
        let _ = fs::remove_dir_all(&root);
    }
}

#[tokio::test]
async fn latest_falls_back() {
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

    let server = serve_routes(listener, routes);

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

    // Tampered channel signatures fail closed even when cached.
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
async fn accepts_mldsa87_signatures() {
    let (root, paths) = temp_paths("mldsa87-comp");
    let seed = [0x5Au8; 32];
    let keyring = ReleaseKeyring::from_mldsa87(vec![crate::update::derive_mldsa87_pubkey(&seed)]);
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

    let server = serve_routes(listener, routes);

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

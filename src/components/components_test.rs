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
    let addr = listener.local_addr().unwrap();
    let routes = Arc::new(routes);
    let handle = tokio::spawn(async move {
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
    });
    (format!("http://127.0.0.1:{}", addr.port()), handle)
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

#[test]
fn allowlist_is_complete() {
    for name in ["tesserax", "model-loader", "mentat", "exlr8enc", "realmark"] {
        assert!(is_allowed_component_name(name));
    }
    assert!(!is_allowed_component_name("unknown-bin"));
}

#[test]
fn asset_fallback_order() {
    let mut assets = BTreeMap::new();
    assets.insert(
        "any".to_string(),
        raw_asset(
            "https://app.kindlingai.dev/dl/any".to_string(),
            "0".repeat(64),
            "ripal.py",
        ),
    );
    let manifest = ComponentManifest {
        name: "realmark".to_string(),
        version: "v19".to_string(),
        assets: assets.clone(),
    };
    let (k, a) = select_asset(&manifest, "darwin-arm64", "metal").unwrap();
    assert_eq!(k, "any");
    assert_eq!(a.bin, "ripal.py");

    assets.insert(
        "darwin-arm64".to_string(),
        raw_asset(
            "https://app.kindlingai.dev/dl/plat".to_string(),
            "1".repeat(64),
            "realmark",
        ),
    );
    let manifest_plat = ComponentManifest {
        name: "realmark".to_string(),
        version: "v19".to_string(),
        assets: assets.clone(),
    };
    assert_eq!(
        select_asset(&manifest_plat, "darwin-arm64", "metal")
            .unwrap()
            .0,
        "darwin-arm64"
    );
    assert_eq!(
        select_asset(&manifest_plat, "linux-x64", "cuda").unwrap().0,
        "any"
    );

    assets.insert(
        "darwin-arm64-metal".to_string(),
        raw_asset(
            "https://app.kindlingai.dev/dl/specific".to_string(),
            "2".repeat(64),
            "realmark-metal",
        ),
    );
    let manifest_specific = ComponentManifest {
        name: "realmark".to_string(),
        version: "v19".to_string(),
        assets,
    };
    assert_eq!(
        select_asset(&manifest_specific, "darwin-arm64", "metal")
            .unwrap()
            .0,
        "darwin-arm64-metal"
    );
}

#[tokio::test]
async fn installs_any_platform() {
    let (root, paths) = temp_paths("realmark-any");
    let (dst_root, dst_paths) = temp_paths("realmark-import");
    let key = SigningKey::from_bytes(&[53u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let payload = b"#!/usr/bin/env python3\nprint('ripal-v19')\n";

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let mut assets = BTreeMap::new();
    assets.insert(
        "any".to_string(),
        raw_asset(
            format!("{base_url}/dl/components/realmark/v19/any/ripal.py"),
            sha256_hex(payload),
            "ripal.py",
        ),
    );
    let manifest = ComponentManifest {
        name: COMPONENT_REALMARK.to_string(),
        version: "v19".to_string(),
        assets,
    };
    let mut routes = make_signed_routes(
        &base_url,
        &key,
        &manifest,
        "/dl/components/realmark/v19/any/ripal.py",
        payload,
        false,
    );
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

    let routes = Arc::new(routes);
    let server = tokio::spawn(async move {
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
    });

    let client = Client::builder().no_proxy().build().unwrap();
    let bin_path = ensure_with_config(
        &client,
        &base_url,
        &paths,
        COMPONENT_REALMARK,
        "latest",
        "metal",
        "darwin-arm64",
        &pubkey,
    )
    .await
    .unwrap();

    let expected_path = paths
        .component_version_dir(COMPONENT_REALMARK, "v19")
        .join("ripal.py");
    assert_eq!(bin_path, expected_path);
    assert_eq!(fs::read(&bin_path).unwrap(), payload);
    #[cfg(unix)]
    assert_eq!(mode_of(&bin_path), 0o755);
    assert_eq!(
        latest_installed_component_bin(&paths, COMPONENT_REALMARK),
        Some(expected_path.clone())
    );

    let checks = verify_components(&paths, &pubkey);
    assert_eq!(checks.len(), 1);
    assert!(checks[0].ok, "verify failed: {:?}", checks[0]);

    // Export from cache and import into fresh state dir offline.
    let bundle = root.join("realmark-bundle.tar.gz");
    let count =
        export_components_from_cache(&paths, &[COMPONENT_REALMARK.to_string()], &bundle, &pubkey)
            .unwrap();
    assert_eq!(count, 1);

    let imported = import_components(&bundle, &dst_paths, &pubkey).unwrap();
    assert_eq!(imported.len(), 1);
    assert_eq!(imported[0].name, COMPONENT_REALMARK);
    assert_eq!(imported[0].version, "v19");
    assert_eq!(imported[0].asset_key, "any");
    assert_eq!(fs::read(&imported[0].bin_path).unwrap(), payload);
    #[cfg(unix)]
    assert_eq!(mode_of(&imported[0].bin_path), 0o755);

    // Online portal export also selects "any" asset across any platform/backend.
    let portal_bundle = root.join("realmark-portal.tar.gz");
    let portal_count = export_components_from_portal(
        &client,
        &base_url,
        &[(COMPONENT_REALMARK.to_string(), "v19".to_string())],
        "linux-x64",
        "cuda",
        &portal_bundle,
        &pubkey,
    )
    .await
    .unwrap();
    assert_eq!(portal_count, 1);

    server.abort();
    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&dst_root);
}

#[tokio::test]
async fn installs_and_prunes() {
    let (root, paths) = temp_paths("happy");
    let old_dir = paths.component_version_dir("exlr8enc", "0000old");
    fs::create_dir_all(&old_dir).unwrap();
    fs::write(old_dir.join("exlr8enc"), b"old").unwrap();

    let key = SigningKey::from_bytes(&[11u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let payload = b"#!/bin/sh\necho ok\n";

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let mut assets = BTreeMap::new();
    assets.insert(
        "linux-x64-intel".to_string(),
        raw_asset(
            format!("{base_url}/bin/exlr8enc"),
            sha256_hex(payload),
            "exlr8enc",
        ),
    );
    let manifest = ComponentManifest {
        name: "exlr8enc".to_string(),
        version: "abc123".to_string(),
        assets,
    };
    let routes = Arc::new(make_signed_routes(
        &base_url,
        &key,
        &manifest,
        "/bin/exlr8enc",
        payload,
        false,
    ));
    let server = tokio::spawn(async move {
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
    });

    let client = Client::builder().no_proxy().build().unwrap();
    let bin_path = ensure_with_config(
        &client,
        &base_url,
        &paths,
        "exlr8enc",
        "abc123",
        "intel",
        "linux-x64",
        &pubkey,
    )
    .await
    .unwrap();

    assert_eq!(
        bin_path,
        paths
            .component_version_dir("exlr8enc", "abc123")
            .join("exlr8enc")
    );
    assert_eq!(fs::read(&bin_path).unwrap(), payload);
    #[cfg(unix)]
    assert_eq!(mode_of(&bin_path), 0o755);
    assert!(!old_dir.exists(), "old version directory should be pruned");
    assert_eq!(
        read_component_current_version(&paths, "exlr8enc").as_deref(),
        Some("abc123")
    );
    assert!(paths.component_lock_file("exlr8enc").is_file());

    // Verify passes on installed component.
    let checks = verify_components(&paths, &pubkey);
    assert_eq!(checks.len(), 1);
    assert!(checks[0].ok, "expected verify ok: {:?}", checks[0]);

    server.abort();

    // Cached fast path works even after server stops.
    let cached_path = ensure_with_config(
        &client,
        &base_url,
        &paths,
        "exlr8enc",
        "abc123",
        "intel",
        "linux-x64",
        &pubkey,
    )
    .await
    .unwrap();
    assert_eq!(cached_path, bin_path);

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn extracts_fallback_tarball() {
    let (root, paths) = temp_paths("platform-tar");
    let key = SigningKey::from_bytes(&[31u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());

    let mentatd_bytes = b"#!/bin/sh\necho mentatd\n";
    let serve_bytes = b"#!/bin/sh\necho mentatd-serve\n";
    let tarball = make_tar_gz(&[
        ("mentat-0.28.0/mentatd", mentatd_bytes),
        ("mentat-0.28.0/mentatd-serve", serve_bytes),
        ("mentat-0.28.0/README.md", b"ignored"),
    ]);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let mut file_hashes = BTreeMap::new();
    file_hashes.insert("mentatd".to_string(), sha256_hex(mentatd_bytes));
    file_hashes.insert("mentatd-serve".to_string(), sha256_hex(serve_bytes));

    let mut assets = BTreeMap::new();
    // Platform-only key (no `-cuda` / `-host` suffix).
    assets.insert(
        "linux-x64".to_string(),
        ComponentAsset {
            url: format!("{base_url}/assets/mentat-0.28.0-linux-x64.tar.gz"),
            sha256: sha256_hex(&tarball),
            bin: "mentatd".to_string(),
            format: Some("tar.gz".to_string()),
            files: Some(vec!["mentatd".to_string(), "mentatd-serve".to_string()]),
            file_sha256s: Some(file_hashes),
        },
    );
    let manifest = ComponentManifest {
        name: "mentat".to_string(),
        version: "0.28.0".to_string(),
        assets,
    };
    let routes = Arc::new(make_signed_routes(
        &base_url,
        &key,
        &manifest,
        "/assets/mentat-0.28.0-linux-x64.tar.gz",
        &tarball,
        false,
    ));
    let server = tokio::spawn(async move {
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
    });

    let client = Client::builder().no_proxy().build().unwrap();
    let bin_path = ensure_with_config(
        &client,
        &base_url,
        &paths,
        "mentat",
        "0.28.0",
        "host",
        "linux-x64",
        &pubkey,
    )
    .await
    .unwrap();

    let vdir = paths.component_version_dir("mentat", "0.28.0");
    assert_eq!(bin_path, vdir.join("mentatd"));
    assert_eq!(fs::read(vdir.join("mentatd")).unwrap(), mentatd_bytes);
    assert_eq!(fs::read(vdir.join("mentatd-serve")).unwrap(), serve_bytes);
    assert!(!vdir.join("README.md").exists());
    #[cfg(unix)]
    assert_eq!(mode_of(&vdir.join("mentatd")), 0o755);
    #[cfg(unix)]
    assert_eq!(mode_of(&vdir.join("mentatd-serve")), 0o755);

    let checks = verify_components(&paths, &pubkey);
    assert_eq!(checks.len(), 1);
    assert!(
        checks[0].ok,
        "tar.gz component verification failed: {:?}",
        checks[0]
    );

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
    let (src_root, src_paths) = temp_paths("export-src");
    let (dst_root, dst_paths) = temp_paths("import-dst");
    let key = SigningKey::from_bytes(&[41u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let other_key = SigningKey::from_bytes(&[99u8; 32]);
    let other_pubkey = ReleaseKeyring::from_ed25519(other_key.verifying_key().to_bytes());
    let payload = b"#!/bin/sh\necho tesserax-0.6.12\n";

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let mut assets = BTreeMap::new();
    assets.insert(
        "darwin-arm64".to_string(),
        raw_asset(
            format!("{base_url}/assets/tesserax"),
            sha256_hex(payload),
            "tesserax",
        ),
    );
    let manifest = ComponentManifest {
        name: "tesserax".to_string(),
        version: "0.6.12".to_string(),
        assets,
    };
    let routes = Arc::new(make_signed_routes(
        &base_url,
        &key,
        &manifest,
        "/assets/tesserax",
        payload,
        false,
    ));
    let server = tokio::spawn(async move {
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
    });

    let client = Client::builder().no_proxy().build().unwrap();
    let bundle_path = src_root.join("bundle.tar.gz");
    let count = export_components_from_portal(
        &client,
        &base_url,
        &[("tesserax".to_string(), "0.6.12".to_string())],
        "darwin-arm64",
        "metal",
        &bundle_path,
        &pubkey,
    )
    .await
    .unwrap();
    assert_eq!(count, 1);
    server.abort();

    // Wrong pubkey must reject import leaving destination clean.
    let err = import_components(&bundle_path, &dst_paths, &other_pubkey).unwrap_err();
    assert!(err.to_string().contains("signature"), "got: {err}");
    assert!(!has_any_installed_file(&dst_paths.components_dir()));

    // Correct pubkey succeeds completely offline.
    let imported = import_components(&bundle_path, &dst_paths, &pubkey).unwrap();
    assert_eq!(imported.len(), 1);
    assert_eq!(imported[0].name, "tesserax");
    assert_eq!(imported[0].version, "0.6.12");
    assert_eq!(fs::read(&imported[0].bin_path).unwrap(), payload);
    assert_eq!(
        read_component_current_version(&dst_paths, "tesserax").as_deref(),
        Some("0.6.12")
    );

    // Cache export from dst_paths also works offline.
    let re_export = dst_root.join("re-export.tar.gz");
    let re_count =
        export_components_from_cache(&dst_paths, &["tesserax".to_string()], &re_export, &pubkey)
            .unwrap();
    assert_eq!(re_count, 1);

    let _ = src_paths;
    let _ = fs::remove_dir_all(&src_root);
    let _ = fs::remove_dir_all(&dst_root);
}

#[test]
fn missing_dll_invalidates() {
    let (root, paths) = temp_paths("missing-dll");
    let dir = paths.component_version_dir(COMPONENT_TESSERAX, "1.0.0");
    fs::create_dir_all(&dir).unwrap();
    let bin = crate::paths::TESSERAX_BIN;
    fs::write(dir.join(bin), b"binary").unwrap();
    let meta = serde_json::json!({
        "asset_key": "windows-x64", "format": "tar.gz", "bin": bin,
        "files": { (bin): "hash", "nvrtc.dll": "hash" }
    });
    fs::write(dir.join(INSTALLED_META_FILENAME), meta.to_string()).unwrap();
    repoint_component_current(&paths, COMPONENT_TESSERAX, "1.0.0").unwrap();
    let resolve = || crate::resolve_tesserax_bin_from(&paths, None, None, None, None);
    assert_eq!(resolve(), None);
    let older = paths.component_version_dir(COMPONENT_TESSERAX, "0.9.0");
    fs::create_dir_all(&older).unwrap();
    fs::write(older.join(bin), b"older").unwrap();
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
        let vdir = paths.component_version_dir("tesserax", ver);
        fs::create_dir_all(&vdir).unwrap();
        fs::write(vdir.join("tesserax"), vec![0u8; 1024]).unwrap();
    }
    repoint_component_current(&paths, "tesserax", "0.6.11").unwrap();

    let report = prune_components(&paths, 1).unwrap();
    assert_eq!(report.removed.len(), 2);
    assert!(report.total_freed_bytes >= 2048);
    assert!(paths.component_version_dir("tesserax", "0.6.11").is_dir());
    assert!(!paths.component_version_dir("tesserax", "0.6.10").exists());
    assert!(!paths.component_version_dir("tesserax", "0.6.12").exists());
    assert_eq!(
        read_component_current_version(&paths, "tesserax").as_deref(),
        Some("0.6.11")
    );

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
        let mut assets = BTreeMap::new();
        assets.insert(
            "linux-x64-cuda".to_string(),
            raw_asset(
                "https://example.invalid/bin".to_string(),
                sha256_hex(payload),
                "exlr8enc",
            ),
        );
        let manifest = ComponentManifest {
            name: "exlr8enc".to_string(),
            version: "v1".to_string(),
            assets,
        };
        let routes = make_signed_routes("", &key, &manifest, "/bin", payload, true);
        let (base_url, srv) = spawn_mock_server(routes).await;
        let err = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "v1",
            "cuda",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap_err();
        assert!(!err.is_unsupported());
        assert!(!has_any_installed_file(&paths.components_dir()));
        srv.abort();
        let _ = fs::remove_dir_all(&root);
    }

    // 2. Name mismatch
    {
        let (root, paths) = temp_paths("name-mismatch");
        let manifest = ComponentManifest {
            name: "model-loader".to_string(),
            version: "v1".to_string(),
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
        let err = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "v1",
            "cuda",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap_err();
        assert!(!err.is_unsupported());
        assert!(!has_any_installed_file(&paths.components_dir()));
        srv.abort();
        let _ = fs::remove_dir_all(&root);
    }

    // 3. Version mismatch
    {
        let (root, paths) = temp_paths("version-mismatch");
        let manifest = ComponentManifest {
            name: "exlr8enc".to_string(),
            version: "v2".to_string(),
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
        let err = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "v1",
            "cuda",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap_err();
        assert!(!err.is_unsupported());
        assert!(!has_any_installed_file(&paths.components_dir()));
        srv.abort();
        let _ = fs::remove_dir_all(&root);
    }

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
        let routes = Arc::new(make_signed_routes(
            &base_url,
            &key,
            &manifest,
            "/bin/exlr8enc",
            payload,
            false,
        ));
        let srv = tokio::spawn(async move {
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
        });

        let err = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "v1",
            "cuda",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap_err();
        assert!(!err.is_unsupported());
        assert!(!has_any_installed_file(&paths.components_dir()));
        srv.abort();
        let _ = fs::remove_dir_all(&root);
    }

    // 5. Missing platform-backend and platform asset => ComponentError::Unsupported
    {
        let (root, paths) = temp_paths("missing-asset");
        let mut assets = BTreeMap::new();
        assets.insert(
            "linux-arm64-cuda".to_string(),
            raw_asset(
                "https://app.kindlingai.dev/dl/components/exlr8enc/v1/bin".to_string(),
                sha256_hex(payload),
                "exlr8enc",
            ),
        );
        let manifest = ComponentManifest {
            name: "exlr8enc".to_string(),
            version: "v1".to_string(),
            assets,
        };
        let routes = make_signed_routes("", &key, &manifest, "/bin", payload, false);
        let (base_url, srv) = spawn_mock_server(routes).await;
        let err = ensure_with_config(
            &client,
            &base_url,
            &paths,
            "exlr8enc",
            "v1",
            "rocm",
            "linux-x64",
            &pubkey,
        )
        .await
        .unwrap_err();
        assert!(err.is_unsupported(), "expected Unsupported, got {err}");
        assert!(!has_any_installed_file(&paths.components_dir()));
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

    let routes = std::sync::Arc::new(routes);
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let routes_clone = std::sync::Arc::clone(&routes);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let routes_inner = std::sync::Arc::clone(&routes_clone);
                    async move {
                        let path = req.uri().path();
                        let resp = match routes_inner.get(path) {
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
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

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

    let routes = std::sync::Arc::new(routes);
    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let routes_clone = std::sync::Arc::clone(&routes);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let routes_inner = std::sync::Arc::clone(&routes_clone);
                    async move {
                        let resp = match routes_inner.get(req.uri().path()) {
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
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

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

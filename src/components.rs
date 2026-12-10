use crate::paths::Paths;
use crate::update::{
    RELEASE_PUBKEY, current_platform, validate_asset_url, verify_manifest_signature,
    verify_sha256_hex,
};
use anyhow::{Context, anyhow};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const COMPONENT_EXLR8ENC: &str = "exlr8enc";
pub const COMPONENT_MODEL_LOADER: &str = "model-loader";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentManifest {
    pub name: String,
    pub version: String,
    pub assets: BTreeMap<String, ComponentAsset>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentAsset {
    pub url: String,
    pub sha256: String,
    pub bin: String,
}

#[derive(Debug)]
pub enum ComponentError {
    Unsupported(String),
    Invalid(String),
    Other(anyhow::Error),
}

impl ComponentError {
    pub fn is_unsupported(&self) -> bool {
        matches!(self, Self::Unsupported(_))
    }
}

impl fmt::Display for ComponentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported(msg) => write!(f, "unsupported component: {msg}"),
            Self::Invalid(msg) => write!(f, "invalid component: {msg}"),
            Self::Other(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ComponentError {}

pub fn is_allowed_component_name(name: &str) -> bool {
    matches!(name, COMPONENT_EXLR8ENC | COMPONENT_MODEL_LOADER)
}

pub fn is_valid_component_version(version: &str) -> bool {
    if version.is_empty()
        || version.len() > 64
        || version == "."
        || version == ".."
        || version.contains("..")
    {
        return false;
    }
    version
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn is_supported_component_backend(backend: &str) -> bool {
    matches!(backend, "cuda" | "rocm" | "metal" | "intel")
}

fn is_safe_bin_name(bin: &str) -> bool {
    !bin.is_empty()
        && bin.len() <= 64
        && bin != "."
        && bin != ".."
        && !bin.contains("..")
        && bin
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Ensures signed component `name` at `version` for `backend` is present under
/// `<state>/components/<name>/<version>/<bin>` (mode 0755) and returns its path.
pub async fn ensure(
    portal_url: &str,
    paths: &Paths,
    name: &str,
    version: &str,
    backend: &str,
) -> Result<PathBuf, ComponentError> {
    let platform = current_platform().map_err(|e| ComponentError::Unsupported(e.to_string()))?;
    let mut builder = Client::builder().timeout(Duration::from_secs(180));
    if portal_url.starts_with("http://127.0.0.1") || portal_url.starts_with("http://localhost") {
        builder = builder.no_proxy();
    }
    let client = builder
        .build()
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;
    ensure_with_config(
        &client,
        portal_url,
        paths,
        name,
        version,
        backend,
        platform,
        RELEASE_PUBKEY,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn ensure_with_config(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    name: &str,
    version: &str,
    backend: &str,
    platform: &str,
    pubkey_bytes: &[u8; 32],
) -> Result<PathBuf, ComponentError> {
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
    if !is_supported_component_backend(backend) {
        return Err(ComponentError::Unsupported(format!(
            "unsupported backend `{backend}` for component `{name}`"
        )));
    }

    let version_dir = paths.component_version_dir(name, version);
    let default_cached = version_dir.join(name);
    if default_cached.is_file() {
        return Ok(default_cached);
    }

    let base = portal_url.trim_end_matches('/');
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
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;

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

    verify_manifest_signature(&manifest_bytes, &sig_b64, pubkey_bytes)
        .map_err(|e| ComponentError::Invalid(e.to_string()))?;

    let manifest: ComponentManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|e| ComponentError::Invalid(format!("failed to parse component manifest: {e}")))?;

    if manifest.name != name {
        return Err(ComponentError::Invalid(format!(
            "manifest name `{}` does not match requested `{name}`",
            manifest.name
        )));
    }
    if manifest.version != version {
        return Err(ComponentError::Invalid(format!(
            "manifest version `{}` does not match requested `{version}`",
            manifest.version
        )));
    }

    let asset_key = format!("{platform}-{backend}");
    let Some(asset) = manifest.assets.get(&asset_key) else {
        return Err(ComponentError::Unsupported(format!(
            "component `{name}` {version} has no asset for `{asset_key}`"
        )));
    };

    if !is_safe_bin_name(&asset.bin) {
        return Err(ComponentError::Invalid(format!(
            "unsafe binary name `{}` in component manifest",
            asset.bin
        )));
    }

    let dest_path = version_dir.join(&asset.bin);
    if dest_path.is_file() {
        return Ok(dest_path);
    }

    validate_asset_url(&asset.url).map_err(|e| ComponentError::Invalid(e.to_string()))?;

    let binary_bytes = client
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
        .map_err(|e| ComponentError::Other(anyhow!(e)))?;

    verify_sha256_hex(&binary_bytes, &asset.sha256)
        .map_err(|e| ComponentError::Invalid(e.to_string()))?;

    write_executable_atomic(&dest_path, &binary_bytes).map_err(ComponentError::Other)?;
    prune_other_versions(&paths.component_dir(name), version);

    Ok(dest_path)
}

fn write_executable_atomic(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    let parent = path.parent().context("missing parent directory")?;
    fs::create_dir_all(parent).with_context(|| format!("failed to create {}", parent.display()))?;

    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("invalid destination path")?;
    let part_path = parent.join(format!(".{file_name}.{}.part", std::process::id()));

    let write_res = (|| -> anyhow::Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o755)
            .open(&part_path)
            .with_context(|| format!("failed to create {}", part_path.display()))?;
        file.write_all(data)
            .with_context(|| format!("failed to write {}", part_path.display()))?;
        file.sync_all()
            .with_context(|| format!("failed to sync {}", part_path.display()))?;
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

fn prune_other_versions(component_dir: &Path, keep_version: &str) {
    let Ok(entries) = fs::read_dir(component_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if name == keep_version {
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

#[cfg(test)]
mod tests {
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
    use sha2::{Digest, Sha256};
    use std::convert::Infallible;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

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

    fn sha256_hex(data: &[u8]) -> String {
        let digest = Sha256::digest(data);
        let mut out = String::with_capacity(64);
        for b in digest {
            out.push_str(&format!("{b:02x}"));
        }
        out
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

    fn has_any_file(dir: &Path) -> bool {
        let Ok(entries) = fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_file() || (p.is_dir() && has_any_file(&p)) {
                return true;
            }
        }
        false
    }

    #[tokio::test]
    async fn ensure_downloads_verifies_sets_mode_and_prunes_old_versions() {
        let (root, paths) = temp_paths("happy");
        let old_dir = paths.component_version_dir("exlr8enc", "0000old");
        fs::create_dir_all(&old_dir).unwrap();
        fs::write(old_dir.join("exlr8enc"), b"old").unwrap();

        let key = SigningKey::from_bytes(&[11u8; 32]);
        let pubkey = key.verifying_key().to_bytes();
        let payload = b"#!/bin/sh\necho ok\n";

        // Bind first, then populate shared route map.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let mut assets = BTreeMap::new();
        assets.insert(
            "linux-x64-intel".to_string(),
            ComponentAsset {
                url: format!("{base_url}/bin/exlr8enc"),
                sha256: sha256_hex(payload),
                bin: "exlr8enc".to_string(),
            },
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
        let mode = fs::metadata(&bin_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o755);
        assert!(!old_dir.exists(), "old version directory should be pruned");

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
    async fn ensure_rejects_bad_sig_name_version_sha_and_missing_asset_leaving_no_file() {
        let key = SigningKey::from_bytes(&[22u8; 32]);
        let pubkey = key.verifying_key().to_bytes();
        let payload = b"binary-payload";
        let client = Client::builder().no_proxy().build().unwrap();

        // 1. Bad signature
        {
            let (root, paths) = temp_paths("bad-sig");
            let mut assets = BTreeMap::new();
            assets.insert(
                "linux-x64-cuda".to_string(),
                ComponentAsset {
                    url: "https://example.invalid/bin".to_string(),
                    sha256: sha256_hex(payload),
                    bin: "exlr8enc".to_string(),
                },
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
            assert!(!has_any_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }

        // 2. Name mismatch (served at exlr8enc URL, signed manifest claims model-loader)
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
            assert!(!has_any_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }

        // 3. Version mismatch (served at v1 URL, signed manifest claims v2)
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
            assert!(!has_any_file(&paths.components_dir()));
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
                ComponentAsset {
                    url: format!("{base_url}/bin/exlr8enc"),
                    sha256: "0".repeat(64),
                    bin: "exlr8enc".to_string(),
                },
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
            assert!(!has_any_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }

        // 5. Missing platform-backend asset => ComponentError::Unsupported
        {
            let (root, paths) = temp_paths("missing-asset");
            let mut assets = BTreeMap::new();
            assets.insert(
                "linux-arm64-cuda".to_string(),
                ComponentAsset {
                    url: "https://app.kindlingai.dev/dl/components/exlr8enc/v1/bin".to_string(),
                    sha256: sha256_hex(payload),
                    bin: "exlr8enc".to_string(),
                },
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
            assert!(!has_any_file(&paths.components_dir()));
            srv.abort();
            let _ = fs::remove_dir_all(&root);
        }
    }
}

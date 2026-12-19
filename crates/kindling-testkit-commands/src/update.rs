use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signer, SigningKey};
use flate2::Compression;
use flate2::write::GzEncoder;
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use kindling_commands::update::{
    ReleaseAsset, ReleaseKeyring, ReleaseManifest, run_update_watcher_full,
};
use kindling_components::components::{COMPONENT_TESSERAX, ComponentAsset, ComponentManifest};
use kindling_core::install_origin::InstallOrigin;
use kindling_core::metrics::MetricsStore;
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::proto::UpdateSpec;
use kindling_daemon::proxy::IdleTracker;
use kindling_runtime::supervisor::Supervisor;
use kindling_testkit::temp_state_dir;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tar::{Builder, Header};
use tokio::sync::watch;

pub fn state_with_versions(prefix: &str, versions: &[&str], current: &str) -> (PathBuf, Paths) {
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

pub fn make_tarball(entries: &[(&str, &[u8])]) -> Vec<u8> {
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

pub fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

pub fn sign_manifest(key: &SigningKey, manifest: &ReleaseManifest) -> (Vec<u8>, String) {
    let bytes = serde_json::to_vec_pretty(manifest).unwrap();
    let sig = key.sign(&bytes);
    let sig_b64 = format!("{}\n", STANDARD.encode(sig.to_bytes()));
    (bytes, sig_b64)
}

pub fn make_manifest(version: &str, platform: &str, sha256: &str) -> ReleaseManifest {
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
    (format!("http://{addr}"), serve_updates(listener, routes))
}

fn serve_updates(
    listener: tokio::net::TcpListener,
    routes: BTreeMap<String, Vec<u8>>,
) -> tokio::task::JoinHandle<()> {
    let routes = Arc::new(routes);
    tokio::spawn(async move {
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
    })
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

pub async fn watch_tesserax(
    paths: &Paths,
    base_url: &str,
    pubkey: ReleaseKeyring,
    origin: InstallOrigin,
    (platform, backend): (&str, &str),
    (version, now): (&str, bool),
    (window_ms, poll_ms): (u64, u64),
) {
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
    let busy_guard = (!now).then(|| idle.begin());
    let (_update_tx, update_rx) = watch::channel(Some(UpdateSpec {
        version: version.to_string(),
        now,
        channel: Some("stable".to_string()),
        tesserax_version: Some("0.7.0".to_string()),
    }));
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let watcher = tokio::spawn(run_update_watcher_full(
        client,
        base_url.to_string(),
        paths.clone(),
        origin,
        backend.to_string(),
        "0.6.11".to_string(),
        Some(platform.to_string()),
        Arc::clone(&supervisor),
        idle,
        pubkey,
        "0.2.0".to_string(),
        Duration::from_millis(window_ms),
        Duration::from_millis(poll_ms),
        update_rx,
        shutdown_tx,
        shutdown_rx.clone(),
    ));

    if let Some(busy_guard) = busy_guard {
        // tesserax downloads during the request. Restart awaits idle.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !*shutdown_rx.borrow(),
            "must not restart while request is in flight"
        );

        drop(busy_guard);
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while !*shutdown_rx.borrow() {
            shutdown_rx.changed().await.unwrap();
        }
    })
    .await
    .expect(if now {
        "tesserax component update should trigger clean restart"
    } else {
        "should restart once idle window elapses"
    });
    watcher.await.unwrap();
}

use kindling_commands::update::{
    CliUpdateOutcome, apply_verified_update, release_keyring, run_cli_update, watch_with_origin,
};
use kindling_components::components::ComponentChannelPointer;
pub struct Package {
    pub paths: Paths,
    pub manifest: Vec<u8>,
    pub signature: String,
    pub tar: Vec<u8>,
    pub ring: ReleaseKeyring,
    platform: &'static str,
    current: &'static str,
    root: PathBuf,
}
impl Package {
    pub fn new(
        label: &str,
        seed: u8,
        versions: &[&'static str],
        version: &str,
        platform: &'static str,
        files: &[(&str, &[u8])],
    ) -> Self {
        let current = *versions.last().unwrap();
        let (root, paths) = state_with_versions(label, versions, current);
        let key = SigningKey::from_bytes(&[seed; 32]);
        let ring = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
        let tar = make_tarball(files);
        let (manifest, signature) =
            sign_manifest(&key, &make_manifest(version, platform, &sha256_hex(&tar)));
        Self {
            paths,
            manifest,
            signature,
            tar,
            ring,
            platform,
            current,
            root,
        }
    }
    pub fn linux(label: &str, seed: u8) -> Self {
        Self::new(
            label,
            seed,
            &["0.1.0"],
            "0.2.0",
            "linux-x64",
            &[("kindling", b"new-k"), ("tesserax", b"new-t")],
        )
    }
    pub fn sign(&mut self, seed: u8, version: &str) {
        let key = SigningKey::from_bytes(&[seed; 32]);
        let manifest = make_manifest(version, self.platform, &sha256_hex(&self.tar));
        (self.manifest, self.signature) = sign_manifest(&key, &manifest);
    }
    pub fn apply(&self, version: &str) -> anyhow::Result<ReleaseManifest> {
        apply_verified_update(
            &self.paths,
            &self.manifest,
            &self.signature,
            &self.ring,
            version,
            self.current,
            self.platform,
            &self.tar,
        )
    }
    pub fn unchanged(&self) {
        current_link(&self.paths, self.current);
        assert!(!self.paths.versions_dir().join("0.2.0").exists());
    }
}
impl Drop for Package {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
pub fn current_link(paths: &Paths, want: &str) {
    assert_eq!(
        fs::read_link(paths.current_dir()).unwrap(),
        PathBuf::from("versions").join(want)
    );
}
pub async fn package_update(
    paths: &Paths,
    origin: InstallOrigin,
    platform: &str,
) -> CliUpdateOutcome {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(200))
        .build()
        .unwrap();

    run_cli_update(
        &client,
        "http://127.0.0.1:9",
        paths,
        origin,
        Some("stable"),
        false,
        release_keyring(),
        "0.2.0",
        platform,
    )
    .await
    .unwrap()
}
pub fn brew_watcher(
    paths: &Paths,
) -> (
    watch::Sender<Option<UpdateSpec>>,
    watch::Sender<bool>,
    watch::Receiver<bool>,
    tokio::task::JoinHandle<()>,
) {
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

    let watcher = tokio::spawn(watch_with_origin(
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

    (_update_tx, shutdown_tx, shutdown_rx, watcher)
}
pub async fn stable_server() -> (String, ReleaseKeyring, tokio::task::JoinHandle<()>) {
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
    (base_url, pubkey, server)
}
pub const FAKE_BIN: &[u8] = b"#!/bin/sh\necho tesserax-0.7.0\n";
pub async fn engine_server(
    seed: u8,
    (platform, backend): (&str, &str),
) -> (String, ReleaseKeyring, tokio::task::JoinHandle<()>) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let ring = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let routes = build_tesserax_routes(&url, &key, "0.7.0", platform, backend, FAKE_BIN);
    (url, ring, serve_updates(listener, routes))
}
pub fn directive(now: bool) -> Option<UpdateSpec> {
    Some(UpdateSpec {
        version: "0.2.0".into(),
        now,
        channel: Some("stable".into()),
        tesserax_version: None,
    })
}

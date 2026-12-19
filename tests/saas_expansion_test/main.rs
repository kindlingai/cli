use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_MAX_AGE, AUTHORIZATION, CONNECTION, CONTENT_TYPE, HeaderValue, ORIGIN,
    SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_PROTOCOL, UPGRADE, VARY,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::guard::{DiskReader, GIB};
use kindling::link::ActiveLink;
use kindling::machine::parse_machine_json;
use kindling::metrics::{MetricsStore, now_epoch_ms};
use kindling::net::Interface;
use kindling::paths::{InstallMode, Paths};
use kindling::proto::{
    ApiKeyEntry, ClusterSpec, DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs,
    InstanceReason, InstanceState, LocalNetworkSpec, RouterRoute, RouterSpec, SyncRequest,
    SyncResponse,
};
use kindling::proxy::{
    IdleTracker, ProxyBody, ProxyContext, handle_request, portal_origin, run_proxy,
};
use kindling::recipe::validate_recipe;
use kindling::supervisor::{Supervisor, validate_cluster_spec};
use kindling::sync::run_control_loop;
use reqwest::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock, mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::{WebSocketStream, connect_async};

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-saas-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

fn pick_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn pick_cluster_ports() -> (u16, u16) {
    let mut found = Vec::new();
    for port in 29500..=29599 {
        if let Ok(l) = std::net::TcpListener::bind(("127.0.0.1", port)) {
            found.push(l);
            if found.len() == 2 {
                let p0 = found[0].local_addr().unwrap().port();
                let p1 = found[1].local_addr().unwrap().port();
                drop(found);
                return (p0, p1);
            }
        }
    }
    panic!("no two free ports in 29500..=29599");
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN
        .get_or_init(|| {
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "test",
                "--offline",
                "-p",
                "kindling-components",
                "--no-run",
                "--test",
                "fake_tesserax",
                "--message-format=json",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"));
            if cfg!(not(debug_assertions)) {
                cmd.arg("--release");
            }

            let output = cmd.output().expect("invoke cargo to locate fake_tesserax");
            assert!(
                output.status.success(),
                "building fake_tesserax failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );

            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let Ok(val) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
                    && val
                        .get("target")
                        .and_then(|t| t.get("name"))
                        .and_then(|v| v.as_str())
                        == Some("fake_tesserax")
                    && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
                {
                    return PathBuf::from(exe);
                }
            }
            panic!("fake_tesserax executable not found in cargo JSON output");
        })
        .clone()
}

fn sha256_hex(s: &str) -> String {
    let digest = Sha256::digest(s.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

struct PlentyDisk;

impl DiskReader for PlentyDisk {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        500 * GIB
    }
}

fn fake_probe() -> kindling::machine::MachineProbe {
    parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"Fake GPU 128GB","backend":"cuda","device_arch":"sm_121","driver":"580.95","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":100.0,"host_memory_gb":128.0,"host_available_gb":100.0}"#,
        "test-box".to_string(),
    )
    .unwrap()
}

fn make_recipe(name: &str) -> String {
    format!(
        r#"name = "{name}"
about = "Test recipe for {name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
max_model_len = 8192
slots = 2
"#
    )
}

fn make_cluster_recipe(name: &str) -> String {
    format!(
        r#"name = "{name}"
about = "Cluster test recipe for {name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
moe = "tp"
sums = "host"
sum_wire = "bf16"
"#
    )
}

fn make_instance(
    id: &str,
    name: &str,
    start_seq: u64,
    cluster: Option<ClusterSpec>,
) -> DesiredInstance {
    let recipe_toml = if cluster.is_some() {
        make_cluster_recipe(name)
    } else {
        make_recipe(name)
    };
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq,
        catalog_id: name.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml,
        budget_bytes: 4 * GIB,
        disk_bytes: 1024 * 1024,
        min_tesserax: Some("0.6.0".to_string()),
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(2),
            served_model_name: Some(name.to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster,
    }
}

fn empty_req(method: Method, uri: &str, headers: &[(&str, &str)]) -> Request<ProxyBody> {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let body = Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed();
    builder.body(body).unwrap()
}

fn make_test_ctx(prefix: &str, tesserax: PathBuf) -> (PathBuf, ProxyContext) {
    let state_dir = temp_state_dir(prefix);
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let metrics = MetricsStore::new();
    let supervisor = Supervisor::with_disk_reader(
        paths.clone(),
        tesserax,
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics),
    );
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let idle = IdleTracker::new();
    let ctx = ProxyContext::new(
        paths,
        fake_probe(),
        "0.6.11".to_string(),
        supervisor,
        metrics,
        active_link,
        idle,
    );
    (state_dir, ctx)
}

mod cluster_test;
mod routing_test;

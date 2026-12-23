use crate::temp_state_dir;
use bytes::Bytes;
use http::{Method, Request};
use http_body_util::{BodyExt, Full};
use kindling_core::machine::parse_machine_json;
use kindling_core::metrics::MetricsStore;
use kindling_core::proto::{
    ApiKeyEntry, DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs,
};
use kindling_daemon::link::ActiveLink;
use kindling_daemon::proxy::{
    IdleTracker, ProxyBody, ProxyContext, daemon_proxy_context, handle_request, run_proxy,
};
use kindling_local::paths::{InstallMode, Paths};
use kindling_runtime::guard::{DiskReader, GIB};
use kindling_runtime::supervisor::Supervisor;
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{RwLock, watch};
pub fn sha256_hex(s: &str) -> String {
    let digest = Sha256::digest(s.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub fn make_key(secret: &str) -> ApiKeyEntry {
    let sha256 = sha256_hex(secret);
    let id = format!("key_{}", &sha256[..8]);
    ApiKeyEntry { id, sha256 }
}

struct PlentyDisk;

impl DiskReader for PlentyDisk {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        500 * GIB
    }
}

pub fn make_test_ctx(prefix: &str, tesserax: PathBuf) -> (PathBuf, ProxyContext) {
    let state_dir = temp_state_dir(prefix);
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let probe = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"Fake GPU","backend":"cuda","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":100.0,"host_memory_gb":128.0,"host_available_gb":100.0}"#,
        "test-host".into(),
    )
    .unwrap();
    let metrics = MetricsStore::new();
    let supervisor = Supervisor::with_disk_reader(
        paths.clone(),
        tesserax,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        true,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics),
    );
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let idle = IdleTracker::new();
    let ctx = daemon_proxy_context(
        paths,
        probe,
        "0.6.7".to_string(),
        supervisor,
        metrics,
        active_link,
        idle,
    );
    (state_dir, ctx)
}

pub fn empty_req(method: Method, uri: &str, headers: &[(&str, &str)]) -> Request<ProxyBody> {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let body = Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed();
    builder.body(body).unwrap()
}

pub fn sample_instance(id: &str, name: &str) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq: 1,
        catalog_id: name.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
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
        ),
        recipe_json: None,
        budget_bytes: 2 * GIB,
        disk_bytes: 1024 * 1024,
        min_tesserax: Some("0.4.21".to_string()),
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(2),
            served_model_name: Some(name.to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

pub async fn configure_proxy(
    ctx: &ProxyContext,
    bind: &str,
    port: u16,
    keys: Vec<ApiKeyEntry>,
    instances: Vec<DesiredInstance>,
) {
    kindling_daemon::proxy::daemon_status(ctx)
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: bind.to_string(),
                port,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys,
            instances,
            ..Default::default()
        })
        .await;
}

pub async fn proxy_get(
    ctx: &ProxyContext,
    peer: SocketAddr,
    uri: &str,
    headers: &[(&str, &str)],
) -> http::Response<ProxyBody> {
    handle_request(ctx.clone(), peer, empty_req(Method::GET, uri, headers)).await
}

pub fn status_peers() -> (SocketAddr, SocketAddr, SocketAddr, SocketAddr) {
    let loopback_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 41000);
    let loopback_v6 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 41001);
    let lan_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)), 41002);
    let lan_v6 = SocketAddr::new(IpAddr::V6("2001:db8::1".parse().unwrap()), 41003);
    (loopback_v4, loopback_v6, lan_v4, lan_v6)
}

pub async fn start_lan(
    ctx: &ProxyContext,
    port1: u16,
    k1: &ApiKeyEntry,
    k2: &ApiKeyEntry,
    inst: &DesiredInstance,
) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>, Client) {
    // Start LAN mode with both keys, one LLM.
    configure_proxy(
        ctx,
        "0.0.0.0",
        port1,
        vec![k1.clone(), k2.clone()],
        vec![inst.clone()],
    )
    .await;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_task = tokio::spawn(run_proxy(ctx.clone(), shutdown_rx));
    let client = Client::builder().no_proxy().build().unwrap();
    (shutdown_tx, proxy_task, client)
}

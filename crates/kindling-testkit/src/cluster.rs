use crate::{pick_free_port, temp_state_dir};
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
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
use kindling::paths::{InstallMode, Paths};
use kindling::proto::{
    ApiKeyEntry, ClusterSpec, DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs,
    RouterRoute, RouterSpec, SyncRequest, SyncResponse,
};
use kindling::proxy::{IdleTracker, ProxyBody, ProxyContext, daemon_proxy_context};
use kindling::supervisor::Supervisor;
use kindling::sync::run_control_loop;
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock, watch};
pub mod control;

pub mod routing;

pub fn pick_cluster_ports() -> (u16, u16) {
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

pub fn sha256_hex(s: &str) -> String {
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

pub fn make_instance(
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
        recipe_json: None,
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

pub fn make_test_ctx(prefix: &str, tesserax: PathBuf) -> (PathBuf, ProxyContext) {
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
        true,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics),
    );
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let idle = IdleTracker::new();
    let ctx = daemon_proxy_context(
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

#[derive(Default)]
pub struct ClusterPortalState {
    pub desired_by_tok: HashMap<String, (u64, DesiredState)>,
    pub last_sync_by_tok: HashMap<String, SyncRequest>,
}

pub fn rank_paths() -> (PathBuf, PathBuf, Paths, Paths) {
    let dir0 = temp_state_dir("cluster-r0");
    let dir1 = temp_state_dir("cluster-r1");
    let paths0 = Paths::with_root(dir0.clone(), InstallMode::User);
    let paths1 = Paths::with_root(dir1.clone(), InstallMode::User);
    paths0.ensure_layout().unwrap();
    paths1.ensure_layout().unwrap();
    fs::write(paths0.token_file(), "tok-rank0\n").unwrap();
    fs::write(paths1.token_file(), "tok-rank1\n").unwrap();
    (dir0, dir1, paths0, paths1)
}

pub fn rank_instances(peers: &[String]) -> (u16, u16, DesiredInstance, DesiredInstance) {
    let proxy_port0 = pick_free_port();
    let proxy_port1 = pick_free_port();

    let inst0_base = make_instance(
        "clst00000000",
        "cluster-model",
        1,
        Some(ClusterSpec {
            run_id: "run000000001".to_string(),
            rank: 0,
            peers: peers.to_vec(),
            verbs: vec![],
            launch_at: None,
            mentat: None,
        }),
    );
    let inst1_base = make_instance(
        "clst00000001",
        "cluster-model",
        1,
        Some(ClusterSpec {
            run_id: "run000000001".to_string(),
            rank: 1,
            peers: peers.to_vec(),
            verbs: vec![],
            launch_at: None,
            mentat: None,
        }),
    );
    (proxy_port0, proxy_port1, inst0_base, inst1_base)
}

pub async fn rank_portal(
    proxy_port0: u16,
    proxy_port1: u16,
    inst0_base: &DesiredInstance,
    inst1_base: &DesiredInstance,
) -> Arc<Mutex<ClusterPortalState>> {
    let portal_state = Arc::new(Mutex::new(ClusterPortalState::default()));
    {
        let mut st = portal_state.lock().await;
        st.desired_by_tok.insert(
            "tok-rank0".to_string(),
            (
                1,
                DesiredState {
                    settings: DesiredSettings {
                        bind: "127.0.0.1".to_string(),
                        port: proxy_port0,
                        headroom_bytes: 8 * GIB,
                        auto_update: true,
                        ..Default::default()
                    },
                    instances: vec![inst0_base.clone()],
                    ..Default::default()
                },
            ),
        );
        st.desired_by_tok.insert(
            "tok-rank1".to_string(),
            (
                1,
                DesiredState {
                    settings: DesiredSettings {
                        bind: "127.0.0.1".to_string(),
                        port: proxy_port1,
                        headroom_bytes: 8 * GIB,
                        auto_update: true,
                        ..Default::default()
                    },
                    instances: vec![inst1_base.clone()],
                    ..Default::default()
                },
            ),
        );
    }
    portal_state
}

pub async fn serve_ranks(
    portal_state: &Arc<Mutex<ClusterPortalState>>,
) -> (u16, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let portal_port = listener.local_addr().unwrap().port();
    let (portal_stop_tx, mut portal_stop_rx) = watch::channel(false);
    let st_srv = Arc::clone(portal_state);
    let portal_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Ok((stream, _)) = listener.accept() => {
                    let st = Arc::clone(&st_srv);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let st = Arc::clone(&st);
                            async move {
                                let tok = req
                                    .headers()
                                    .get(AUTHORIZATION)
                                    .and_then(|v| v.to_str().ok())
                                    .and_then(|s| s.strip_prefix("Bearer "))
                                    .unwrap_or("")
                                    .to_string();
                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                let parsed: SyncRequest = serde_json::from_slice(&body).unwrap();
                                let applied = parsed.applied_generation;
                                let mut guard = st.lock().await;
                                guard.last_sync_by_tok.insert(tok.clone(), parsed);
                                let (generation, desired) = guard.desired_by_tok.get(&tok).cloned().unwrap();
                                sync_reply(generation, 1, (applied != generation).then_some(desired), false)
                            }
                        });
                        let _ = auto::Builder::new(TokioExecutor::new())
                            .serve_connection(io, svc)
                            .await;
                    });
                }
                _ = portal_stop_rx.changed() => {
                    if *portal_stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });
    (portal_port, portal_stop_tx, portal_task)
}

pub fn supervisor(paths: &Paths, bin: PathBuf, metrics: Arc<MetricsStore>) -> Arc<Supervisor> {
    Supervisor::with_disk_reader(
        paths.clone(),
        bin,
        "0.6.11".to_string(),
        true,
        128 * GIB,
        true,
        Arc::new(PlentyDisk),
        metrics,
    )
}

pub fn start_sync(
    paths: &Paths,
    bin: PathBuf,
    portal_port: u16,
    stop_rx: watch::Receiver<bool>,
) -> (
    Arc<Supervisor>,
    tokio::task::JoinHandle<()>,
    watch::Receiver<Option<kindling::proto::UpdateSpec>>,
) {
    let metrics = MetricsStore::new();
    let sup = supervisor(paths, bin, metrics.clone());
    let (upd_tx, upd_rx) = watch::channel(None);
    let sync_task = tokio::spawn(run_control_loop(
        Client::builder().no_proxy().build().unwrap(),
        format!("http://127.0.0.1:{portal_port}"),
        paths.clone(),
        fake_probe(),
        "0.6.11".to_string(),
        Arc::clone(&sup),
        metrics,
        Arc::new(RwLock::new(None)),
        upd_tx,
        stop_rx,
    ));
    (sup, sync_task, upd_rx)
}

pub async fn launch_ranks(
    portal_state: &Arc<Mutex<ClusterPortalState>>,
    inst0_base: &DesiredInstance,
    inst1_base: &DesiredInstance,
    seq: u64,
) {
    let launch_ts = (now_epoch_ms() / 1000) + 1;
    {
        let mut st = portal_state.lock().await;
        for (tok, mut inst) in [
            ("tok-rank0", inst0_base.clone()),
            ("tok-rank1", inst1_base.clone()),
        ] {
            inst.start_seq = seq;
            inst.cluster.as_mut().unwrap().launch_at = Some(launch_ts);
            let entry = st.desired_by_tok.get_mut(tok).unwrap();
            entry.0 += 1;
            entry.1.instances = vec![inst];
        }
    }
}

pub async fn set_realtime(
    ctx: &ProxyContext,
    proxy_port: u16,
    key_entry: &ApiKeyEntry,
    realtime: bool,
) {
    kindling::proxy::daemon_status(ctx)
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "0.0.0.0".to_string(),
                port: proxy_port,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                realtime,
                playground: false,
                ..Default::default()
            },
            keys: vec![key_entry.clone()],
            instances: vec![make_instance("rt0000000001", "rt-model", 1, None)],
            ..Default::default()
        })
        .await;
}

pub async fn start_remote(ctx_b: &ProxyContext, port_b: u16, fleet_key: &str) {
    let fleet_entry = ApiKeyEntry {
        id: "key_fleet".to_string(),
        sha256: sha256_hex(fleet_key),
    };

    // Daemon B: LAN mode with key_fleet and running `remote-llm`.
    kindling::proxy::daemon_status(ctx_b)
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "0.0.0.0".to_string(),
                port: port_b,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![fleet_entry],
            instances: vec![make_instance("bbbb11110001", "remote-llm", 1, None)],
            ..Default::default()
        })
        .await;
}

pub fn control_paths(label: &str, token: &str) -> (PathBuf, Paths) {
    let dir = temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::write(paths.token_file(), token).unwrap();
    (dir, paths)
}

fn sync_reply(
    generation: u64,
    interval_s: u64,
    desired: Option<DesiredState>,
    ws: bool,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let resp = SyncResponse {
        generation,
        interval_s,
        update: None,
        desired,
        server_time: Some(now_epoch_ms()),
        ws,
    };
    Ok::<_, Infallible>(
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
            .unwrap(),
    )
}

pub fn kill_rank(follower_pid_file: &std::path::Path) -> bool {
    let follower_pid: u32 = fs::read_to_string(follower_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let _ = fs::remove_file(follower_pid_file);
    kindling::osproc::kill_pid(follower_pid)
}

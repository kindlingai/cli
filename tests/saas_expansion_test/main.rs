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
use kindling_testkit::{fake_tesserax_bin, pick_free_port, temp_state_dir};
use reqwest::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock, mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::{WebSocketStream, connect_async};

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

fn check_cluster_keys() {
    // Valid moe/sums/sum_wire values.
    for moe in ["ep", "tp", "ep+1", "ep+16", "tp2", "tp12"] {
        let toml = format!(
            "name = \"ok\"\n[weights]\nhf = \"a/b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\nmoe = \"{moe}\"\nsums = \"arx\"\nsum_wire = \"fp8\"\n"
        );
        assert!(validate_recipe(&toml).is_ok(), "moe={moe} should pass");
    }
    for bad_moe in ["ep+0", "tp0", "ep+", "tp;x", "dp", ""] {
        let toml = format!(
            "name = \"bad\"\n[weights]\nhf = \"a/b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\nmoe = \"{bad_moe}\"\n"
        );
        assert!(validate_recipe(&toml).is_err(), "moe={bad_moe} must fail");
    }
    // Shared recipes may set `parts` (Tessera's REMOTE_ALLOW).
    for forbidden in [
        "rank = 0",
        "peers = \"10.0.0.1:29500\"",
        "verbs = \"mlx5_0\"",
        "ring = \"eth0\"",
        "sums = \"invalid\"",
        "sum_wire = \"int4\"",
    ] {
        let toml = format!(
            "name = \"bad\"\n[weights]\nhf = \"a/b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\n{forbidden}\n"
        );
        assert!(validate_recipe(&toml).is_err(), "{forbidden} must fail");
    }
}

fn check_networks() {
    // ClusterSpec validation against local interfaces.
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(10, 110, 0, 1), 24)],
        default_route: false,
        rdma: vec![],
    }];

    let lan = ["10.110.0.1:29500", "10.110.0.2:29500"];
    let local = ["127.0.0.1:29500", "127.0.0.1:29501"];
    let off_net = [lan[0], "203.0.113.5:29500"];
    let bad_port = ["127.0.0.1:29499", local[1]];
    for (case, rank, peers, verbs, valid) in [
        ("LAN", 0, lan, vec![], true),
        ("loopback", 1, local, vec![], true),
        ("off network", 0, off_net, vec![], false),
        ("invalid port", 0, bad_port, vec![], false),
        ("invalid rank", 2, local, vec![], false),
        (
            "unknown RDMA verb",
            0,
            local,
            vec!["nonexistent_hca_999".into()],
            false,
        ),
    ] {
        let spec = ClusterSpec {
            run_id: "c1d2e3f4a5b6".to_string(),
            rank,
            peers: peers.into_iter().map(String::from).collect(),
            verbs,
            launch_at: None,
            mentat: None,
        };
        let result = validate_cluster_spec(&spec, &ifaces);
        if valid {
            assert!(result.is_ok(), "{case}");
        } else {
            assert!(result.is_err(), "{case}");
        }
    }
}

#[derive(Default)]
struct ClusterPortalState {
    desired_by_tok: HashMap<String, (u64, DesiredState)>,
    last_sync_by_tok: HashMap<String, SyncRequest>,
}

fn rank_paths() -> (PathBuf, PathBuf, Paths, Paths) {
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

fn rank_instances(peers: &[String]) -> (u16, u16, DesiredInstance, DesiredInstance) {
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

async fn rank_portal(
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

async fn serve_ranks(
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
                                let resp = SyncResponse {
                                    generation,
                                    interval_s: 1,
                                    update: None,
                                    desired: (applied != generation).then_some(desired),
                                    server_time: Some(now_epoch_ms()),
                                    ws: false,
                                };
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header(CONTENT_TYPE, "application/json")
                                        .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                                        .unwrap(),
                                )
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

fn supervisor(paths: &Paths, bin: PathBuf, metrics: Arc<MetricsStore>) -> Arc<Supervisor> {
    Supervisor::with_disk_reader(
        paths.clone(),
        bin,
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        metrics,
    )
}

fn start_sync(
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

async fn wait_armed(sup0: &Supervisor, sup1: &Supervisor) {
    // Armed daemons report memory needs and network inventory.
    let mut s0 = Vec::new();
    let mut s1 = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            s0 = sup0.statuses().await;
            s1 = sup1.statuses().await;
            if s0.first().is_some_and(|s| s.state == InstanceState::Armed)
                && s1.first().is_some_and(|s| s.state == InstanceState::Armed)
            {
                assert!(
                    s0[0].need_bytes.is_some(),
                    "expected need_bytes on Armed rank 0"
                );
                assert!(
                    s1[0].need_bytes.is_some(),
                    "expected need_bytes on Armed rank 1"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for Armed: r0={s0:?} r1={s1:?}"));
}

async fn check_inventory(portal_state: &Arc<Mutex<ClusterPortalState>>) {
    // Verify SyncRequest carried `net` inventory.
    {
        let st = portal_state.lock().await;
        assert!(
            st.last_sync_by_tok
                .get("tok-rank0")
                .is_some_and(|r| r.net.is_some()),
            "SyncRequest must include net inventory"
        );
    }
}

async fn launch_ranks(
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

async fn wait_launch(sup0: &Supervisor, sup1: &Supervisor, follower_pid_file: &Path) {
    // Wait for rank 0 Running, follower Loading (no endpoint).
    let mut s0 = Vec::new();
    let mut s1 = Vec::new();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            s0 = sup0.statuses().await;
            s1 = sup1.statuses().await;
            if s0
                .first()
                .is_some_and(|s| s.state == InstanceState::Running)
                && s1
                    .first()
                    .is_some_and(|s| s.state == InstanceState::Loading)
                && follower_pid_file.exists()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for cluster launch: r0={s0:?} r1={s1:?}"));
    assert_eq!(sup0.running_endpoints().await.len(), 1);
    assert!(
        sup1.running_endpoints().await.is_empty(),
        "follower rank must never register a RunningEndpoint"
    );
}

async fn kill_follower(
    sup0: &Supervisor,
    sup1: &Supervisor,
    follower_pid_file: &Path,
    paths0: &Paths,
) {
    // Killing the follower fails both ranks, no restart.
    let follower_pid: u32 = fs::read_to_string(follower_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let _ = fs::remove_file(follower_pid_file);
    assert!(kindling::osproc::kill_pid(follower_pid));

    let mut s0 = Vec::new();
    let mut s1 = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            s0 = sup0.statuses().await;
            s1 = sup1.statuses().await;
            if s0.first().is_some_and(|s| {
                s.state == InstanceState::Failed && s.reason == Some(InstanceReason::RankExit)
            }) && s1.first().is_some_and(|s| {
                s.state == InstanceState::Failed && s.reason == Some(InstanceReason::RankExit)
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for rank_exit: r0={s0:?} r1={s1:?}"));
    // Confirm halted.json persisted need_bytes. The instance does not restart locally.
    let halted0: Value =
        serde_json::from_str(&fs::read_to_string(paths0.halted_file()).unwrap()).unwrap();
    assert_eq!(halted0["clst00000000"]["reason"], "rank_exit");
    assert!(halted0["clst00000000"]["need_bytes"].as_u64().is_some());
}

async fn wait_relaunch(sup0: &Supervisor, sup1: &Supervisor) {
    let mut s0 = Vec::new();
    let mut s1 = Vec::new();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            s0 = sup0.statuses().await;
            s1 = sup1.statuses().await;
            if s0
                .first()
                .is_some_and(|s| s.start_seq == 2 && s.state == InstanceState::Running)
                && s1
                    .first()
                    .is_some_and(|s| s.start_seq == 2 && s.state == InstanceState::Loading)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for start_seq=2 relaunch: r0={s0:?} r1={s1:?}"));
}

async fn missed_launch(peers: &[String], real_fake: &Path) -> (PathBuf, Paths, Arc<Supervisor>) {
    // Launches over five seconds late must fail.
    let dir_miss = temp_state_dir("cluster-missed");
    let paths_miss = Paths::with_root(dir_miss.clone(), InstallMode::User);
    paths_miss.ensure_layout().unwrap();
    let sup_miss = supervisor(&paths_miss, real_fake.to_owned(), MetricsStore::new());
    let past_launch_s = (now_epoch_ms() / 1000).saturating_sub(30);
    let missed_inst = make_instance(
        "clst00000002",
        "missed-model",
        1,
        Some(ClusterSpec {
            run_id: "run000000002".to_string(),
            rank: 0,
            peers: peers.to_vec(),
            verbs: vec![],
            launch_at: Some(past_launch_s),
            mentat: None,
        }),
    );
    sup_miss
        .apply_desired(DesiredState {
            instances: vec![missed_inst],
            ..Default::default()
        })
        .await;
    let mut st = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            st = sup_miss.statuses().await;
            if st.first().is_some_and(|s| {
                s.state == InstanceState::Failed && s.reason == Some(InstanceReason::MissedLaunch)
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected missed_launch: {st:?}"));
    (dir_miss, paths_miss, sup_miss)
}

async fn reject_peer(sup_miss: &Arc<Supervisor>, paths_miss: &Paths) {
    // Reject external peers before writing the recipe.
    let bad_peer_inst = make_instance(
        "clst00000003",
        "bad-peer-model",
        1,
        Some(ClusterSpec {
            run_id: "run000000003".to_string(),
            rank: 0,
            peers: vec!["127.0.0.1:29500".into(), "203.0.113.5:29500".into()],
            verbs: vec![],
            launch_at: None,
            mentat: None,
        }),
    );
    sup_miss
        .apply_desired(DesiredState {
            instances: vec![bad_peer_inst],
            ..Default::default()
        })
        .await;
    let st = sup_miss.statuses().await;
    assert_eq!(st.len(), 1);
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::InvalidRecipe));
    assert!(
        !paths_miss.instance_recipe_file("clst00000003").exists(),
        "recipe.toml must not be written when cluster spec validation fails"
    );
}

async fn set_realtime(
    ctx: &ProxyContext,
    proxy_port: u16,
    key_entry: &ApiKeyEntry,
    realtime: bool,
) {
    ctx.status
        .as_ref()
        .unwrap()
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

async fn check_disabled(http_client: &Client, proxy_port: u16, api_secret: &str) {
    // Wait for rt-model to come up.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(resp) = http_client
                .get(format!("http://127.0.0.1:{proxy_port}/v1/models"))
                .bearer_auth(api_secret)
                .send()
                .await
                && resp.status().is_success()
                && let Ok(val) = resp.json::<Value>().await
                && val["data"].as_array().is_some_and(|a| {
                    a.iter()
                        .any(|m| m["id"] == "rt-model" && m["realtime"] == true)
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for rt-model"));

    // settings.realtime == false -> 501.
    let r501 = http_client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/realtime"))
        .bearer_auth(api_secret)
        .send()
        .await
        .unwrap();
    assert_eq!(r501.status().as_u16(), 501);
}

async fn reject_websockets(ws_url: &str, api_secret: &str) {
    // LAN mode without key -> 401.
    let no_key_req = ws_url.into_client_request().unwrap();
    let err = connect_async(no_key_req).await.unwrap_err();
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        }
        other => panic!("expected HTTP 401, got {other:?}"),
    }

    // Foreign Origin -> 403.
    let mut bad_origin_req = ws_url.into_client_request().unwrap();
    bad_origin_req.headers_mut().insert(
        SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("realtime, openai-insecure-api-key.{api_secret}")).unwrap(),
    );
    bad_origin_req
        .headers_mut()
        .insert(ORIGIN, HeaderValue::from_static("https://evil.example"));
    let err = connect_async(bad_origin_req).await.unwrap_err();
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        }
        other => panic!("expected HTTP 403, got {other:?}"),
    }
}

async fn echo_realtime(ws_url: &str, api_secret: &str) {
    // Valid key and portal Origin echo, recording metrics.
    let mut ok_req = ws_url.into_client_request().unwrap();
    ok_req.headers_mut().insert(
        SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("realtime, openai-insecure-api-key.{api_secret}")).unwrap(),
    );
    ok_req
        .headers_mut()
        .insert(ORIGIN, HeaderValue::from_str(&portal_origin()).unwrap());

    let (mut ws, resp) = connect_async(ok_req).await.expect("realtime WS connect");
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(
        resp.headers()
            .get(SEC_WEBSOCKET_PROTOCOL)
            .and_then(|v| v.to_str().ok()),
        Some("realtime")
    );

    ws.send(Message::Text("hello realtime".into()))
        .await
        .unwrap();
    let reply = ws.next().await.unwrap().unwrap();
    assert_eq!(reply, Message::Text("hello realtime".into()));
    let _ = ws.close(None).await;
    drop(ws);
}

async fn check_usage(ctx: &ProxyContext) {
    // Wait for the close handler to record the metric.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let pending = ctx.metrics.prepare_sync_buckets(now_epoch_ms()).await;
    let rt_route = pending
        .buckets
        .iter()
        .flat_map(|b| b.routes.iter())
        .find(|r| r.route == "/v1/realtime")
        .expect("expected /v1/realtime route metric");
    assert_eq!(rt_route.r2xx, 1, "101 realtime upgrade must count in r2xx");
}

async fn start_remote(ctx_b: &ProxyContext, port_b: u16, fleet_key: &str) {
    let fleet_entry = ApiKeyEntry {
        id: "key_fleet".to_string(),
        sha256: sha256_hex(fleet_key),
    };

    // Daemon B: LAN mode with key_fleet and running `remote-llm`.
    ctx_b
        .status
        .as_ref()
        .unwrap()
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

mod cluster_test;
mod routing_test;

fn control_paths(label: &str, token: &str) -> (PathBuf, Paths) {
    let dir = temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::write(paths.token_file(), token).unwrap();
    (dir, paths)
}

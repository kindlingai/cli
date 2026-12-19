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

#[test]
fn validates_cluster_spec() {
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

    // ClusterSpec validation against local interfaces.
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(10, 110, 0, 1), 24)],
        default_route: false,
        rdma: vec![],
    }];

    let valid_lan = ClusterSpec {
        run_id: "c1d2e3f4a5b6".to_string(),
        rank: 0,
        peers: vec!["10.110.0.1:29500".into(), "10.110.0.2:29500".into()],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    };
    assert!(validate_cluster_spec(&valid_lan, &ifaces).is_ok());

    let valid_loopback = ClusterSpec {
        run_id: "c1d2e3f4a5b6".to_string(),
        rank: 1,
        peers: vec!["127.0.0.1:29500".into(), "127.0.0.1:29501".into()],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    };
    assert!(validate_cluster_spec(&valid_loopback, &ifaces).is_ok());

    // Peer outside local network -> rejected.
    let off_net = ClusterSpec {
        run_id: "c1d2e3f4a5b6".to_string(),
        rank: 0,
        peers: vec!["10.110.0.1:29500".into(), "203.0.113.5:29500".into()],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    };
    assert!(validate_cluster_spec(&off_net, &ifaces).is_err());

    // Port outside 29500..=29599 -> rejected.
    let bad_port = ClusterSpec {
        run_id: "c1d2e3f4a5b6".to_string(),
        rank: 0,
        peers: vec!["127.0.0.1:29499".into(), "127.0.0.1:29501".into()],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    };
    assert!(validate_cluster_spec(&bad_port, &ifaces).is_err());

    // Rank out of range -> rejected.
    let bad_rank = ClusterSpec {
        run_id: "c1d2e3f4a5b6".to_string(),
        rank: 2,
        peers: vec!["127.0.0.1:29500".into(), "127.0.0.1:29501".into()],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    };
    assert!(validate_cluster_spec(&bad_rank, &ifaces).is_err());

    // Nonexistent RDMA verb -> rejected.
    let bad_verb = ClusterSpec {
        run_id: "c1d2e3f4a5b6".to_string(),
        rank: 0,
        peers: vec!["127.0.0.1:29500".into(), "127.0.0.1:29501".into()],
        verbs: vec!["nonexistent_hca_999".into()],
        launch_at: None,
        mentat: None,
    };
    assert!(validate_cluster_spec(&bad_verb, &ifaces).is_err());
}

#[tokio::test]
async fn two_daemon_cluster() {
    let (p0, p1) = pick_cluster_ports();
    let peers = vec![format!("127.0.0.1:{p0}"), format!("127.0.0.1:{p1}")];

    let dir0 = temp_state_dir("cluster-r0");
    let dir1 = temp_state_dir("cluster-r1");
    let paths0 = Paths::with_root(dir0.clone(), InstallMode::User);
    let paths1 = Paths::with_root(dir1.clone(), InstallMode::User);
    paths0.ensure_layout().unwrap();
    paths1.ensure_layout().unwrap();
    fs::write(paths0.token_file(), "tok-rank0\n").unwrap();
    fs::write(paths1.token_file(), "tok-rank1\n").unwrap();

    let follower_pid_file = dir1.join("follower.pid");
    let real_fake = fake_tesserax_bin();

    let proxy_port0 = pick_free_port();
    let proxy_port1 = pick_free_port();

    let inst0_base = make_instance(
        "clst00000000",
        "cluster-model",
        1,
        Some(ClusterSpec {
            run_id: "run000000001".to_string(),
            rank: 0,
            peers: peers.clone(),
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
            peers: peers.clone(),
            verbs: vec![],
            launch_at: None,
            mentat: None,
        }),
    );

    #[derive(Default)]
    struct ClusterPortalState {
        desired_by_tok: HashMap<String, (u64, DesiredState)>,
        last_sync_by_tok: HashMap<String, SyncRequest>,
    }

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

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let portal_port = listener.local_addr().unwrap().port();
    let (portal_stop_tx, mut portal_stop_rx) = watch::channel(false);
    let st_srv = Arc::clone(&portal_state);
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

    let metrics0 = MetricsStore::new();
    let metrics1 = MetricsStore::new();
    let sup0 = Supervisor::with_disk_reader(
        paths0.clone(),
        real_fake.clone(),
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics0),
    );
    let sup1 = Supervisor::with_disk_reader(
        paths1.clone(),
        real_fake.clone(),
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics1),
    );

    let (stop_tx, stop_rx) = watch::channel(false);
    let (upd0_tx, _upd0_rx) = watch::channel(None);
    let (upd1_tx, _upd1_rx) = watch::channel(None);
    let portal_url = format!("http://127.0.0.1:{portal_port}");

    let sync0 = tokio::spawn(run_control_loop(
        Client::builder().no_proxy().build().unwrap(),
        portal_url.clone(),
        paths0.clone(),
        fake_probe(),
        "0.6.11".to_string(),
        Arc::clone(&sup0),
        Arc::clone(&metrics0),
        Arc::new(RwLock::new(None)),
        upd0_tx,
        stop_rx.clone(),
    ));
    let sync1 = tokio::spawn(run_control_loop(
        Client::builder().no_proxy().build().unwrap(),
        portal_url,
        paths1.clone(),
        fake_probe(),
        "0.6.11".to_string(),
        Arc::clone(&sup1),
        Arc::clone(&metrics1),
        Arc::new(RwLock::new(None)),
        upd1_tx,
        stop_rx.clone(),
    ));

    // 1. Both daemons reach Armed and report need_bytes + net inventory.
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

    // 2. Portal sets launch_at soon. Launch without refetching.
    let launch_ts = (now_epoch_ms() / 1000) + 1;
    {
        let mut st = portal_state.lock().await;
        for (tok, mut inst) in [
            ("tok-rank0", inst0_base.clone()),
            ("tok-rank1", inst1_base.clone()),
        ] {
            inst.cluster.as_mut().unwrap().launch_at = Some(launch_ts);
            let entry = st.desired_by_tok.get_mut(tok).unwrap();
            entry.0 += 1;
            entry.1.instances = vec![inst];
        }
    }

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

    // 3. Killing the follower fails both ranks, no restart.
    let follower_pid: u32 = fs::read_to_string(&follower_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let _ = fs::remove_file(&follower_pid_file);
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
    // Confirm halted.json persisted need_bytes and no local restart occurs.
    let halted0: Value =
        serde_json::from_str(&fs::read_to_string(paths0.halted_file()).unwrap()).unwrap();
    assert_eq!(halted0["clst00000000"]["reason"], "rank_exit");
    assert!(halted0["clst00000000"]["need_bytes"].as_u64().is_some());

    // 4. Higher start_seq relaunches cleanly.
    let relaunch_ts = (now_epoch_ms() / 1000) + 1;
    {
        let mut st = portal_state.lock().await;
        for (tok, mut inst) in [
            ("tok-rank0", inst0_base.clone()),
            ("tok-rank1", inst1_base.clone()),
        ] {
            inst.start_seq = 2;
            inst.cluster.as_mut().unwrap().launch_at = Some(relaunch_ts);
            let entry = st.desired_by_tok.get_mut(tok).unwrap();
            entry.0 += 1;
            entry.1.instances = vec![inst];
        }
    }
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

    let _ = stop_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync0.await;
    let _ = sync1.await;
    let _ = portal_task.await;
    sup0.stop_all().await;
    sup1.stop_all().await;

    // 5. Missed launch_at (>5 s in the past) -> failed / missed_launch.
    let dir_miss = temp_state_dir("cluster-missed");
    let paths_miss = Paths::with_root(dir_miss.clone(), InstallMode::User);
    paths_miss.ensure_layout().unwrap();
    let sup_miss = Supervisor::with_disk_reader(
        paths_miss.clone(),
        real_fake.clone(),
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        MetricsStore::new(),
    );
    let past_launch_s = (now_epoch_ms() / 1000).saturating_sub(30);
    let missed_inst = make_instance(
        "clst00000002",
        "missed-model",
        1,
        Some(ClusterSpec {
            run_id: "run000000002".to_string(),
            rank: 0,
            peers: peers.clone(),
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

    // 6. Peer outside local network -> failed / invalid_recipe BEFORE writing recipe.toml.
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

    sup_miss.stop_all().await;
    let _ = fs::remove_dir_all(&dir0);
    let _ = fs::remove_dir_all(&dir1);
    let _ = fs::remove_dir_all(&dir_miss);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desired_profile_exists() {
    let dir = temp_state_dir("portal-profile");
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        MetricsStore::new(),
    );
    let mut inst = make_instance("prof00000001", "profile-model", 1, None);
    inst.profile = Some("missing".to_string());
    inst.knobs.default_reasoning_effort = Some("high".to_string());
    sup.apply_desired(DesiredState {
        instances: vec![inst],
        ..Default::default()
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st.len(), 1);
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::InvalidRecipe));
    assert!(!paths.instance_recipe_file("prof00000001").exists());
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_control_wakes() {
    let state_dir = temp_state_dir("ws-wake");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::write(paths.token_file(), "kdm_ws_test_token\n").unwrap();

    let (poke_tx, poke_rx) = mpsc::channel::<String>(8);
    let poke_rx = Arc::new(Mutex::new(Some(poke_rx)));
    let ws_connected = Arc::new(tokio::sync::Notify::new());
    let ws_disconnected = Arc::new(tokio::sync::Notify::new());
    let sync_times: Arc<Mutex<Vec<Instant>>> = Arc::new(Mutex::new(Vec::new()));
    let revoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let probe_port = pick_free_port();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let portal_port = listener.local_addr().unwrap().port();
    let (portal_stop_tx, mut portal_stop_rx) = watch::channel(false);

    let ws_conn_srv = Arc::clone(&ws_connected);
    let ws_disc_srv = Arc::clone(&ws_disconnected);
    let sync_times_srv = Arc::clone(&sync_times);
    let revoked_srv = Arc::clone(&revoked);
    let poke_rx_srv = Arc::clone(&poke_rx);

    let portal_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Ok((stream, _)) = listener.accept() => {
                    let ws_conn = Arc::clone(&ws_conn_srv);
                    let ws_disc = Arc::clone(&ws_disc_srv);
                    let sync_times = Arc::clone(&sync_times_srv);
                    let revoked = Arc::clone(&revoked_srv);
                    let poke_rx = Arc::clone(&poke_rx_srv);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |mut req: Request<Incoming>| {
                            let ws_conn = Arc::clone(&ws_conn);
                            let ws_disc = Arc::clone(&ws_disc);
                            let sync_times = Arc::clone(&sync_times);
                            let revoked = Arc::clone(&revoked);
                            let poke_rx = Arc::clone(&poke_rx);
                            async move {
                                let path = req.uri().path().to_string();
                                if path == "/api/v1/agent/ws" {
                                    assert_eq!(
                                        req.headers().get(AUTHORIZATION).and_then(|v| v.to_str().ok()),
                                        Some("Bearer kdm_ws_test_token")
                                    );
                                    assert_eq!(
                                        req.headers().get("X-Protocol-Version").and_then(|v| v.to_str().ok()),
                                        Some("1")
                                    );
                                    let ws_key = req
                                        .headers()
                                        .get(SEC_WEBSOCKET_KEY)
                                        .unwrap()
                                        .to_str()
                                        .unwrap()
                                        .to_string();
                                    let accept = derive_accept_key(ws_key.as_bytes());
                                    let upgrade = hyper::upgrade::on(&mut req);
                                    let rx_opt = poke_rx.lock().await.take();
                                    tokio::spawn(async move {
                                        if let Ok(upgraded) = upgrade.await {
                                            let mut ws = WebSocketStream::from_raw_socket(
                                                TokioIo::new(upgraded),
                                                Role::Server,
                                                None,
                                            )
                                            .await;
                                            ws_conn.notify_waiters();
                                            let mut rx = rx_opt;
                                            loop {
                                                tokio::select! {
                                                    msg = async {
                                                        match rx {
                                                            Some(ref mut r) => r.recv().await,
                                                            None => std::future::pending().await,
                                                        }
                                                    } => {
                                                        match msg {
                                                            Some(txt) => {
                                                                if ws.send(Message::Text(txt)).await.is_err() {
                                                                    break;
                                                                }
                                                            }
                                                            None => break,
                                                        }
                                                    }
                                                    incoming = ws.next() => {
                                                        match incoming {
                                                            Some(Ok(Message::Text(t))) if t == "ping" => {
                                                                let _ = ws.send(Message::Text("pong".into())).await;
                                                            }
                                                            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                                            _ => {}
                                                        }
                                                    }
                                                }
                                            }
                                            ws_disc.notify_waiters();
                                        }
                                    });
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::SWITCHING_PROTOCOLS)
                                            .header(UPGRADE, "websocket")
                                            .header(CONNECTION, "Upgrade")
                                            .header(SEC_WEBSOCKET_ACCEPT, accept)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    );
                                }

                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                let parsed: SyncRequest = serde_json::from_slice(&body).unwrap();
                                sync_times.lock().await.push(Instant::now());

                                if revoked.load(Ordering::SeqCst) {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::UNAUTHORIZED)
                                            .header(CONTENT_TYPE, "application/json")
                                            .body(Full::new(Bytes::from_static(
                                                b"{\"error\":\"machine_revoked\"}",
                                            )))
                                            .unwrap(),
                                    );
                                }

                                let desired = if parsed.applied_generation == 0 {
                                    Some(DesiredState {
                                        local_network: Some(LocalNetworkSpec {
                                            self_id: "m_ws_test".to_string(),
                                            link_key: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_string(),
                                            probe_port,
                                            peers: vec![],
                                        }),
                                        ..Default::default()
                                    })
                                } else {
                                    None
                                };
                                let resp = SyncResponse {
                                    generation: 1,
                                    interval_s: 10,
                                    update: None,
                                    desired,
                                    server_time: Some(now_epoch_ms()),
                                    ws: true,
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
                            .serve_connection_with_upgrades(io, svc)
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

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics),
    );
    let (stop_tx, stop_rx) = watch::channel(false);
    let (upd_tx, _upd_rx) = watch::channel(None);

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

    // Wait for WS connection after initial sync.
    tokio::time::timeout(Duration::from_secs(5), ws_connected.notified())
        .await
        .expect("WS client must connect when ws=true");
    assert!(sup.link_reports().await.is_some());

    // Poking "sync" must sync within 1s despite 10s interval.
    let before_count = sync_times.lock().await.len();
    let poke_sent = Instant::now();
    poke_tx.send("sync".to_string()).await.unwrap();

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if sync_times.lock().await.len() > before_count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected sync within 1 s of WS poke (interval_s=10)"));
    assert!(poke_sent.elapsed() < Duration::from_secs(1));

    // A 401 machine_revoked poke disconnects WS and stops probing.
    revoked.store(true, Ordering::SeqCst);
    poke_tx.send("sync".to_string()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), ws_disconnected.notified())
        .await
        .expect("WS connection must close on 401 machine_revoked");
    assert!(
        sup.link_reports().await.is_none(),
        "net probe must stop on 401 machine_revoked"
    );

    let _ = stop_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync_task.await;
    let _ = portal_task.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn heartbeat_during_apply() {
    let state_dir = temp_state_dir("slow-apply");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::write(paths.token_file(), "kdm_slow_apply_token\n").unwrap();

    // The fake engine sleeps in `size`, inside admission.
    let inst_dir = paths.instance_dir("slow00000001");
    fs::create_dir_all(&inst_dir).unwrap();
    fs::write(inst_dir.join("fake-size-delay-ms"), "4000").unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let portal_port = listener.local_addr().unwrap().port();
    let reported: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let reported_srv = Arc::clone(&reported);
    let portal_task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let reported = Arc::clone(&reported_srv);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let reported = Arc::clone(&reported);
                    async move {
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let parsed: SyncRequest = serde_json::from_slice(&body).unwrap();
                        reported.lock().await.push(parsed.applied_generation);
                        // Like the portal: resend until reported applied.
                        let desired = (parsed.applied_generation == 0).then(|| DesiredState {
                            instances: vec![make_instance("slow00000001", "slow-model", 1, None)],
                            ..Default::default()
                        });
                        let resp = SyncResponse {
                            generation: 1,
                            interval_s: 1,
                            update: None,
                            desired,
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
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.11".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics),
    );
    let (stop_tx, stop_rx) = watch::channel(false);
    let (upd_tx, _upd_rx) = watch::channel(None);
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

    let deadline = Instant::now() + Duration::from_secs(20);
    while reported.lock().await.last() != Some(&1) {
        assert!(Instant::now() < deadline, "apply was never reported");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let before_applied = reported.lock().await.iter().filter(|g| **g == 0).count();
    assert!(
        before_applied >= 3,
        "expected heartbeats during the 4 s apply, got {before_applied}"
    );

    let _ = stop_tx.send(true);
    let _ = sync_task.await;
    portal_task.abort();
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn realtime_ws_proxy() {
    let (ctx_dir, ctx) = make_test_ctx("realtime-ctx", fake_tesserax_bin());
    fs::write(ctx_dir.join("fake-realtime"), b"").unwrap();
    let proxy_port = pick_free_port();

    let api_secret = "kd_realtime_secret_0000000000001";
    let key_entry = ApiKeyEntry {
        id: "key_rt000001".to_string(),
        sha256: sha256_hex(api_secret),
    };

    // Start with realtime = false first.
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
                realtime: false,
                playground: false,
                ..Default::default()
            },
            keys: vec![key_entry.clone()],
            instances: vec![make_instance("rt0000000001", "rt-model", 1, None)],
            ..Default::default()
        })
        .await;

    let (stop_tx, stop_rx) = watch::channel(false);
    let proxy_task = tokio::spawn(run_proxy(ctx.clone(), stop_rx));
    let http_client = Client::builder().no_proxy().build().unwrap();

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

    // 1. settings.realtime == false -> 501.
    let r501 = http_client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/realtime"))
        .bearer_auth(api_secret)
        .send()
        .await
        .unwrap();
    assert_eq!(r501.status().as_u16(), 501);

    // Enable settings.realtime = true.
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
                realtime: true,
                playground: false,
                ..Default::default()
            },
            keys: vec![key_entry.clone()],
            instances: vec![make_instance("rt0000000001", "rt-model", 1, None)],
            ..Default::default()
        })
        .await;

    let ws_url = format!("ws://127.0.0.1:{proxy_port}/v1/realtime?model=rt-model");

    // 2. LAN mode without key -> 401.
    let no_key_req = ws_url.clone().into_client_request().unwrap();
    let err = connect_async(no_key_req).await.unwrap_err();
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        }
        other => panic!("expected HTTP 401, got {other:?}"),
    }

    // 3. Foreign Origin -> 403.
    let mut bad_origin_req = ws_url.clone().into_client_request().unwrap();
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

    // 4. Valid key and portal Origin echo, recording metrics.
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

    let _ = stop_tx.send(true);
    let _ = proxy_task.await;
    ctx.status.as_ref().unwrap().supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&ctx_dir);
}

#[tokio::test]
async fn lan_router_forwards() {
    let tesserax = fake_tesserax_bin();
    let (dir_a, ctx_a) = make_test_ctx("router-a", tesserax.clone());
    let (dir_b, ctx_b) = make_test_ctx("router-b", tesserax);
    let port_a = pick_free_port();
    let port_b = pick_free_port();

    let fleet_key = "kdf_test_fleet_secret_0000000001";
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

    // A: loopback, one local LLM, routes to B and off-LAN.
    ctx_a
        .status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port_a,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            instances: vec![make_instance("aaaa11110001", "local-llm", 1, None)],
            router: Some(RouterSpec {
                key: fleet_key.to_string(),
                routes: vec![
                    RouterRoute {
                        model: "remote-llm".to_string(),
                        workload: "llm".to_string(),
                        realtime: false,
                        addr: format!("127.0.0.1:{port_b}"),
                        machine_id: "mach_b".to_string(),
                    },
                    RouterRoute {
                        model: "off-lan-llm".to_string(),
                        workload: "llm".to_string(),
                        realtime: false,
                        addr: "203.0.113.5:8080".to_string(),
                        machine_id: "mach_evil".to_string(),
                    },
                ],
            }),
            ..Default::default()
        })
        .await;

    let (stop_tx, stop_rx) = watch::channel(false);
    let task_a = tokio::spawn(run_proxy(ctx_a.clone(), stop_rx.clone()));
    let task_b = tokio::spawn(run_proxy(ctx_b.clone(), stop_rx));
    let client = Client::builder().no_proxy().build().unwrap();

    // Wait for both daemons to start their local models.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ok_a = client
                .get(format!("http://127.0.0.1:{port_a}/v1/models"))
                .send()
                .await
                .ok()
                .and_then(|r| r.status().is_success().then_some(r));
            let ok_b = client
                .get(format!("http://127.0.0.1:{port_b}/v1/models"))
                .bearer_auth(fleet_key)
                .send()
                .await
                .ok()
                .and_then(|r| r.status().is_success().then_some(r));
            if let (Some(ra), Some(rb)) = (ok_a, ok_b) {
                let va: Value = ra.json().await.unwrap();
                let vb: Value = rb.json().await.unwrap();
                let has_local = va["data"]
                    .as_array()
                    .is_some_and(|arr| arr.iter().any(|m| m["id"] == "local-llm"));
                let has_remote = vb["data"]
                    .as_array()
                    .is_some_and(|arr| arr.iter().any(|m| m["id"] == "remote-llm"));
                if has_local && has_remote {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for A and B"));

    // 1. A's model list has remote-llm, never off-lan-llm.
    let models_a: Value = client
        .get(format!("http://127.0.0.1:{port_a}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = models_a["data"].as_array().unwrap();
    assert!(
        arr.iter()
            .any(|m| m["id"] == "local-llm" && m["kindling_workload"] == "llm")
    );
    assert!(arr.iter().any(|m| {
        m["id"] == "remote-llm"
            && m["kindling_machine"] == "mach_b"
            && m["kindling_workload"] == "llm"
    }));
    assert!(
        !arr.iter().any(|m| m["id"] == "off-lan-llm"),
        "off-LAN route must be ignored"
    );

    // 2. Forwarded GET /v1/models omits remote routes.
    let models_fwd: Value = client
        .get(format!("http://127.0.0.1:{port_a}/v1/models"))
        .header("X-Kindling-Forwarded", "1")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !models_fwd["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "remote-llm")
    );

    // 3. Stream `remote-llm` via A, despite A's local LLM.
    let resp = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .json(&json!({"model": "remote-llm", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("remote-llm")
    );
    let body = resp.text().await.unwrap();
    assert!(body.contains("\"model\":\"remote-llm\""));
    assert!(body.contains("[DONE]"));

    // 4. Metrics land on B (`key_fleet`), not A.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let buckets_a = ctx_a.metrics.prepare_sync_buckets(now_epoch_ms()).await;
    assert!(
        buckets_a.buckets.is_empty(),
        "forwarding proxy must not record local metrics"
    );
    let buckets_b = ctx_b.metrics.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(buckets_b.buckets.len(), 1);
    assert_eq!(buckets_b.buckets[0].by_key.get("key_fleet"), Some(&1));

    // 5. Daemon B rejects wrong bearer with 401.
    let bad_b = client
        .post(format!("http://127.0.0.1:{port_b}/v1/chat/completions"))
        .bearer_auth("kdf_wrong_secret")
        .json(&json!({"model": "remote-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_b.status().as_u16(), 401);

    // 6. A request carrying X-Kindling-Forwarded is NEVER forwarded again.
    let loop_resp = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .header("X-Kindling-Forwarded", "1")
        .json(&json!({"model": "remote-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        loop_resp.status().as_u16(),
        200,
        "when X-Kindling-Forwarded skips remote routes and 1 local candidate exists, it serves locally instead of forwarding to B"
    );
    assert_eq!(
        loop_resp
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("local-llm")
    );
    let _ = loop_resp.text().await;

    // No local candidates + X-Kindling-Forwarded: 503, never forwarded.
    ctx_a
        .status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port_a,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            instances: vec![],
            router: Some(RouterSpec {
                key: fleet_key.to_string(),
                routes: vec![RouterRoute {
                    model: "remote-llm".to_string(),
                    workload: "llm".to_string(),
                    realtime: false,
                    addr: format!("127.0.0.1:{port_b}"),
                    machine_id: "mach_b".to_string(),
                }],
            }),
            ..Default::default()
        })
        .await;
    let no_loop = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .header("X-Kindling-Forwarded", "1")
        .json(&json!({"model": "remote-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(no_loop.status().as_u16(), 503);

    // 7. Off-LAN route is rejected -> 404 (or not routable).
    let off_lan = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .json(&json!({"model": "off-lan-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(off_lan.status().as_u16(), 404);

    let _ = stop_tx.send(true);
    let _ = task_a.await;
    let _ = task_b.await;
    ctx_a.status.as_ref().unwrap().supervisor.stop_all().await;
    ctx_b.status.as_ref().unwrap().supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&dir_a);
    let _ = fs::remove_dir_all(&dir_b);
}

#[tokio::test]
async fn playground_cors_preflight() {
    let (state_dir, ctx) = make_test_ctx("cors", PathBuf::from("/nonexistent/tesserax"));
    let peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 51234);
    let allowed_origin = portal_origin();

    // 1. Playground + LAN: keyless preflight, 401 keeps CORS.
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "0.0.0.0".to_string(),
                port: 8080,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                realtime: false,
                playground: true,
                ..Default::default()
            },
            keys: vec![],
            ..Default::default()
        })
        .await;

    // Portal preflight: 204 with CORS headers, no key.
    let preflight = handle_request(
        ctx.clone(),
        peer,
        empty_req(
            Method::OPTIONS,
            "/v1/chat/completions",
            &[("origin", &allowed_origin)],
        ),
    )
    .await;
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some(allowed_origin.as_str())
    );
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_ALLOW_METHODS)
            .and_then(|v| v.to_str().ok()),
        Some("GET, POST, OPTIONS")
    );
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_ALLOW_HEADERS)
            .and_then(|v| v.to_str().ok()),
        Some("authorization, content-type, x-api-key")
    );
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-private-network")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_MAX_AGE)
            .and_then(|v| v.to_str().ok()),
        Some("600")
    );
    assert_eq!(
        preflight.headers().get(VARY).and_then(|v| v.to_str().ok()),
        Some("Origin")
    );

    // Error response (401) from portal origin still receives CORS headers.
    let err_resp = handle_request(
        ctx.clone(),
        peer,
        empty_req(Method::GET, "/v1/models", &[("origin", &allowed_origin)]),
    )
    .await;
    assert_eq!(err_resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        err_resp
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some(allowed_origin.as_str())
    );
    assert_eq!(
        err_resp.headers().get(VARY).and_then(|v| v.to_str().ok()),
        Some("Origin")
    );

    // /kindling/status NEVER gets CORS headers even from portal origin!
    let status_resp = handle_request(
        ctx.clone(),
        peer,
        empty_req(
            Method::GET,
            "/kindling/status",
            &[("origin", &allowed_origin)],
        ),
    )
    .await;
    assert_eq!(status_resp.status(), StatusCode::OK);
    assert!(
        status_resp
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );

    // Foreign origins never get CORS headers.
    let foreign_opt = handle_request(
        ctx.clone(),
        peer,
        empty_req(
            Method::OPTIONS,
            "/v1/models",
            &[("origin", "https://other.example")],
        ),
    )
    .await;
    assert_ne!(foreign_opt.status(), StatusCode::NO_CONTENT);
    assert!(
        foreign_opt
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );

    let foreign_get = handle_request(
        ctx.clone(),
        peer,
        empty_req(
            Method::GET,
            "/health",
            &[("origin", "https://other.example")],
        ),
    )
    .await;
    assert!(
        foreign_get
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );

    // 2. playground = false -> NO CORS headers even from portal origin.
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: 8080,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                realtime: false,
                playground: false,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;

    let off_opt = handle_request(
        ctx.clone(),
        peer,
        empty_req(
            Method::OPTIONS,
            "/v1/models",
            &[("origin", &allowed_origin)],
        ),
    )
    .await;
    assert!(off_opt.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

    let off_get = handle_request(
        ctx.clone(),
        peer,
        empty_req(Method::GET, "/v1/models", &[("origin", &allowed_origin)]),
    )
    .await;
    assert_eq!(off_get.status(), StatusCode::OK);
    assert!(off_get.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

    let _ = fs::remove_dir_all(&state_dir);
}

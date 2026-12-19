use futures_util::{SinkExt, StreamExt};
use http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_MAX_AGE, HeaderValue, ORIGIN, SEC_WEBSOCKET_PROTOCOL, VARY,
};
use http::{Method, Response, StatusCode};
use kindling::metrics::{MetricsStore, now_epoch_ms};
use kindling::net::Interface;
use kindling::paths::{InstallMode, Paths};
use kindling::proto::{ClusterSpec, DesiredState, InstanceReason, InstanceState};
use kindling::proxy::{ProxyBody, ProxyContext, handle_request, portal_origin};
use kindling::recipe::validate_recipe;
use kindling::supervisor::{Supervisor, validate_cluster_spec};
pub(crate) use kindling_testkit::cluster::*;
use kindling_testkit::temp_state_dir;
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
pub fn check_cluster_keys() {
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

pub fn check_networks() {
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

pub async fn wait_armed(sup0: &Supervisor, sup1: &Supervisor) {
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

pub async fn check_inventory(portal_state: &Arc<Mutex<ClusterPortalState>>) {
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

pub async fn wait_launch(sup0: &Supervisor, sup1: &Supervisor, follower_pid_file: &Path) {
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

pub async fn kill_follower(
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

pub async fn wait_relaunch(sup0: &Supervisor, sup1: &Supervisor) {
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

pub async fn missed_launch(
    peers: &[String],
    real_fake: &Path,
) -> (PathBuf, Paths, Arc<Supervisor>) {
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

pub async fn reject_peer(sup_miss: &Arc<Supervisor>, paths_miss: &Paths) {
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

pub async fn check_disabled(http_client: &Client, proxy_port: u16, api_secret: &str) {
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

pub async fn reject_websockets(ws_url: &str, api_secret: &str) {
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

pub async fn echo_realtime(ws_url: &str, api_secret: &str) {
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

pub async fn check_usage(ctx: &ProxyContext) {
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

pub(crate) mod control;

pub(crate) mod routing;

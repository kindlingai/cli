use kindling_core::machine::MachineProbe;
use kindling_core::metrics::MetricsStore;
use kindling_core::proto::{DesiredSettings, DesiredState, DonateState};
use kindling_daemon::proxy::IdleTracker;
use kindling_local::paths::Paths;
use kindling_runtime::donate::DonateManager;
use kindling_runtime::guard::run_watchdog_with_donate;
use kindling_runtime::supervisor::Supervisor;
pub(crate) use kindling_testkit::donate::*;
use kindling_testkit::find_test_binary;
use kindling_testkit::guard::MockMemoryReader;
use reqwest::Client;
use serde_json::json;
use std::fs;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
async fn serve_mini(paths: &Paths) -> (Arc<Supervisor>, Arc<MetricsStore>, MachineProbe, u16) {
    let tesserax_bin = find_test_binary("fake_tesserax");
    let metrics = MetricsStore::new();
    let probe = make_probe("cuda", 64);
    let supervisor = Supervisor::new(
        paths.clone(),
        tesserax_bin,
        "0.6.11".to_string(),
        true,
        64 * GIB,
        false,
        Arc::clone(&metrics),
    );

    // A running fake instance so proxy forwards a real request.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    drop(listener);

    supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                headroom_bytes: 0,
                auto_update: false,
                realtime: false,
                playground: false,
                ..Default::default()
            },
            instances: vec![loader_instance("inst00000001","cat1",false,16 * GIB,format!(
                    "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
                ))],
            ..DesiredState::default()
        })
        .await;

    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while supervisor.running_endpoints().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(!supervisor.running_endpoints().await.is_empty());
    (supervisor, metrics, probe, proxy_port)
}

async fn wait_encoding(
    donate: &Arc<DonateManager>,
    paths: &Paths,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    donate.apply_desired(Some(donate_spec("e", 100))).await;
    donate.step(shutdown_rx).await;
    assert_eq!(donate.current_state().await, DonateState::Encoding);
    assert!(!donate.busy_file().exists());

    // Wait for fake_exlr8enc to start producing work lines.
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while work_line_count(paths) < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(work_line_count(paths) >= 2);
}

pub async fn check_pause(
    client: &Client,
    proxy_port: u16,
    donate: &Arc<DonateManager>,
    paths: &Paths,
) {
    // A proxied chat must write the busy file within 100ms.
    let (elapsed, ()) = kindling_testkit::timed(async {
        let resp = client
            .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
            .json(&json!({"model": "mini", "messages": [{"role": "user", "content": "hi"}]}))
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
    })
    .await;
    assert!(
        donate.busy_file().exists(),
        "busy file must be created immediately on proxied request"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "proxied request should return promptly"
    );

    // Confirm fake_exlr8enc stopped writing work lines after busy appeared.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let count_after_pause = work_line_count(paths);
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        work_line_count(paths),
        count_after_pause,
        "encoder must not produce work while busy file exists"
    );
}

pub async fn with_encoder(
    test: impl AsyncFnOnce(
        &Client,
        u16,
        &Arc<DonateManager>,
        &Paths,
        &mut watch::Receiver<bool>,
        &Arc<Supervisor>,
    ),
) {
    let (root, paths) = temp_paths("donate-proxy");
    kindling_local::paths::write_atomic(&paths.token_file(), b"machine-tok-proxy\n", true).unwrap();
    let site_state = mock_site(200, "eq_proxy_key");
    let (site_url, site_srv) =
        spawn_mock_site(|auth| assert!(auth.is_none()), Arc::clone(&site_state)).await;
    let (supervisor, metrics, probe, proxy_port) = serve_mini(&paths).await;
    let (donate, idle_real, client): (_, Arc<IdleTracker>, _) =
        attach_donate(&paths, &site_url, &probe, &supervisor).await;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    wait_encoding(&donate, &paths, &mut shutdown_rx).await;
    let proxy_task = start_proxy(
        &paths,
        probe,
        &supervisor,
        &metrics,
        &idle_real,
        &donate,
        &shutdown_rx,
    )
    .await;
    test(
        &client,
        proxy_port,
        &donate,
        &paths,
        &mut shutdown_rx,
        &supervisor,
    )
    .await;
    let _ = shutdown_tx.send(true);
    let _ = proxy_task.await;
    supervisor.stop_all().await;
    let events = root_requests(&paths);
    assert!(!events.is_empty());
    for [mode, selection, request] in events {
        assert_eq!((mode.as_str(), selection.as_str()), ("root", "wanted = []"));
        assert!(request.starts_with("GET /status "));
    }
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

pub async fn check_watchdog(
    supervisor: &Arc<Supervisor>,
    proxy_port: u16,
    donate: &Arc<DonateManager>,
) {
    let recipe = format!(
        "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
    );
    let low_mem = MockMemoryReader::new(100);
    // Give headroom > 0 so watchdog threshold > 100.
    supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                headroom_bytes: 8 * GIB,
                auto_update: false,
                realtime: false,
                playground: false,
                ..Default::default()
            },
            instances: vec![loader_instance(
                "inst00000001",
                "cat1",
                false,
                16 * GIB,
                recipe,
            )],
            donate: Some(donate_spec("e", 100)),
            ..DesiredState::default()
        })
        .await;

    let (wd_stop_tx, wd_stop_rx) = watch::channel(false);
    let wd_task = tokio::spawn(run_watchdog_with_donate(
        Arc::clone(supervisor),
        low_mem,
        None,
        Some(Arc::clone(donate)),
        Duration::from_millis(20),
        wd_stop_rx,
    ));

    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while donate.is_encoder_running().await {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    let _ = wd_stop_tx.send(true);
    let _ = wd_task.await;

    assert!(
        !donate.is_encoder_running().await,
        "watchdog must stop donation encoder first"
    );
    assert!(
        !supervisor.running_endpoints().await.is_empty(),
        "watchdog must leave inference instance running on first eviction when encoder was stopped"
    );
}

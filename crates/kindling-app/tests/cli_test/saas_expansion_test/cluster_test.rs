use super::*;

#[test]
fn validates_cluster_spec() {
    check_cluster_keys();
    check_networks();
}

#[tokio::test]
async fn two_daemon_cluster() {
    let (p0, p1) = pick_cluster_ports();
    let peers = vec![format!("127.0.0.1:{p0}"), format!("127.0.0.1:{p1}")];
    let (dir0, dir1, paths0, paths1) = rank_paths();
    let follower_pid_file = dir1.join("follower.pid");
    let real_fake = fake_tesserax_bin();
    let (proxy_port0, proxy_port1, inst0_base, inst1_base) = rank_instances(&peers);
    let portal_state = rank_portal(proxy_port0, proxy_port1, &inst0_base, &inst1_base).await;
    let (portal_port, portal_stop_tx, portal_task) = serve_ranks(&portal_state).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let (sup0, sync0, _upd0_rx) =
        start_sync(&paths0, real_fake.clone(), portal_port, stop_rx.clone());
    let (sup1, sync1, _upd1_rx) =
        start_sync(&paths1, real_fake.clone(), portal_port, stop_rx.clone());
    wait_armed(&sup0, &sup1).await;
    check_inventory(&portal_state).await;

    // Portal sets launch_at soon. Launch without refetching.
    launch_ranks(&portal_state, &inst0_base, &inst1_base, 1).await;
    wait_launch(&sup0, &sup1, &follower_pid_file).await;
    kill_follower(&sup0, &sup1, &follower_pid_file, &paths0).await;

    // Higher start_seq relaunches cleanly.
    launch_ranks(&portal_state, &inst0_base, &inst1_base, 2).await;
    wait_relaunch(&sup0, &sup1).await;
    let _ = stop_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync0.await;
    let _ = sync1.await;
    let _ = portal_task.await;
    sup0.stop_all().await;
    sup1.stop_all().await;
    let (dir_miss, paths_miss, sup_miss) = missed_launch(&peers, &real_fake).await;
    reject_peer(&sup_miss, &paths_miss).await;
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
    let sup = supervisor(&paths, fake_tesserax_bin(), MetricsStore::new());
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
    let (state_dir, paths) = control_paths("ws-wake", "kdm_ws_test_token\n");
    let (poke_tx, poke_rx) = mpsc::channel::<String>(8);
    let poke_rx = Arc::new(Mutex::new(Some(poke_rx)));
    let ws_connected = Arc::new(tokio::sync::Notify::new());
    let ws_disconnected = Arc::new(tokio::sync::Notify::new());
    let sync_times = Arc::new(Mutex::new(0));
    let revoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let probe_port = pick_free_port();
    let (portal_port, portal_stop_tx, portal_task) = serve_control(
        &ws_connected,
        &ws_disconnected,
        &sync_times,
        &revoked,
        &poke_rx,
        probe_port,
        |headers| {
            assert_eq!(
                headers.get("authorization").and_then(|v| v.to_str().ok()),
                Some("Bearer kdm_ws_test_token")
            );
            assert_eq!(
                headers
                    .get("X-Protocol-Version")
                    .and_then(|v| v.to_str().ok()),
                Some("1")
            );
        },
    )
    .await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let (sup, sync_task, _upd_rx) = start_sync(&paths, fake_tesserax_bin(), portal_port, stop_rx);

    // Wait for WS connection after initial sync.
    tokio::time::timeout(Duration::from_secs(5), ws_connected.notified())
        .await
        .expect("WS client must connect when ws=true");
    // The applier may start the probe after the WS connects.
    tokio::time::timeout(Duration::from_secs(5), async {
        while sup.link_reports().await.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("net probe must start from desired local_network");
    check_poke(&sync_times, &poke_tx).await;
    check_disconnect(&revoked, &poke_tx, &ws_disconnected, &sup).await;
    let _ = stop_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync_task.await;
    let _ = portal_task.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn heartbeat_during_apply() {
    let (state_dir, paths) = control_paths("slow-apply", "kdm_slow_apply_token\n");
    delay_size(&paths);
    let (portal_port, reported, portal_task) = serve_heartbeat().await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let (sup, sync_task, _upd_rx) = start_sync(&paths, fake_tesserax_bin(), portal_port, stop_rx);
    wait_applied(&reported).await;
    let _ = stop_tx.send(true);
    let _ = sync_task.await;
    portal_task.abort();
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

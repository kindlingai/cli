use super::*;

pub async fn serve_control(
    ws_connected: &Arc<tokio::sync::Notify>,
    ws_disconnected: &Arc<tokio::sync::Notify>,
    sync_times: &Arc<Mutex<Vec<Instant>>>,
    revoked: &Arc<std::sync::atomic::AtomicBool>,
    poke_rx: &Arc<Mutex<Option<mpsc::Receiver<String>>>>,
    probe_port: u16,
) -> (u16, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let portal_port = listener.local_addr().unwrap().port();
    let (portal_stop_tx, mut portal_stop_rx) = watch::channel(false);

    let ws_conn_srv = Arc::clone(ws_connected);
    let ws_disc_srv = Arc::clone(ws_disconnected);
    let sync_times_srv = Arc::clone(sync_times);
    let revoked_srv = Arc::clone(revoked);
    let poke_rx_srv = Arc::clone(poke_rx);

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
                                sync_reply(1, 10, desired, true)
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
    (portal_port, portal_stop_tx, portal_task)
}

pub async fn check_poke(sync_times: &Arc<Mutex<Vec<Instant>>>, poke_tx: &mpsc::Sender<String>) {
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
}

pub async fn check_disconnect(
    revoked: &Arc<std::sync::atomic::AtomicBool>,
    poke_tx: &mpsc::Sender<String>,
    ws_disconnected: &Arc<tokio::sync::Notify>,
    sup: &Supervisor,
) {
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
}

pub fn delay_size(paths: &Paths) {
    // The fake engine sleeps in `size`, inside admission.
    let inst_dir = paths.instance_dir("slow00000001");
    fs::create_dir_all(&inst_dir).unwrap();
    fs::write(inst_dir.join("fake-size-delay-ms"), "4000").unwrap();
}

pub async fn serve_heartbeat() -> (u16, Arc<Mutex<Vec<u64>>>, tokio::task::JoinHandle<()>) {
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
    (portal_port, reported, portal_task)
}

pub async fn wait_applied(reported: &Mutex<Vec<u64>>) {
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
}

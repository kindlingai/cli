use super::*;
use crate::proto::RouterRoute;

#[test]
fn inventory_skips_local() {
    assert!(!is_inventory_ipv4(Ipv4Addr::new(127, 0, 0, 1)));
    assert!(!is_inventory_ipv4(Ipv4Addr::new(169, 254, 3, 4)));
    assert!(is_inventory_ipv4(Ipv4Addr::new(192, 168, 1, 5)));
}

#[test]
fn parse_memlock_limits_output() {
    let unlimited = "\
Limit                     Soft Limit           Hard Limit           Units     
Max cpu time              unlimited            unlimited            seconds   
Max locked memory         unlimited            unlimited            bytes     
";
    assert!(parse_proc_limits_memlock(unlimited));

    let capped = "\
Limit                     Soft Limit           Hard Limit           Units     
Max locked memory         65536                65536                bytes     
";
    assert!(!parse_proc_limits_memlock(capped));
}

#[test]
fn cidr_router_filtering() {
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 1, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];
    assert!(ipv4_in_cidr(
        Ipv4Addr::new(192, 168, 1, 21),
        Ipv4Addr::new(192, 168, 1, 10),
        24
    ));
    assert!(!ipv4_in_cidr(
        Ipv4Addr::new(192, 168, 2, 21),
        Ipv4Addr::new(192, 168, 1, 10),
        24
    ));
    assert!(is_local_ip(Ipv4Addr::new(192, 168, 1, 21), &ifaces));
    assert!(!is_local_ip(Ipv4Addr::new(203, 0, 113, 5), &ifaces));

    let spec = RouterSpec {
        key: "kdf_secret".to_string(),
        routes: vec![
            RouterRoute {
                model: "local-peer".to_string(),
                workload: "llm".to_string(),
                realtime: false,
                addr: "192.168.1.21:8080".to_string(),
                machine_id: "m1".to_string(),
            },
            RouterRoute {
                model: "public-peer".to_string(),
                workload: "llm".to_string(),
                realtime: false,
                addr: "203.0.113.5:8080".to_string(),
                machine_id: "m2".to_string(),
            },
            RouterRoute {
                model: "loopback-peer".to_string(),
                workload: "llm".to_string(),
                realtime: false,
                addr: "127.0.0.1:8080".to_string(),
                machine_id: "m3".to_string(),
            },
        ],
    };
    let strict = filter_router_spec(spec.clone(), &ifaces, false);
    assert_eq!(strict.routes.len(), 1);
    assert_eq!(strict.routes[0].model, "local-peer");

    let with_loopback = filter_router_spec(spec, &ifaces, true);
    assert_eq!(with_loopback.routes.len(), 2);
}

#[tokio::test]
async fn udp_rejects_invalid() {
    let key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let (stop_tx, stop_rx) = watch::channel(false);

    let (addr_a, handle_a) = spawn_probe_responder(
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
        "mach_a".to_string(),
        key.to_string(),
        stop_rx.clone(),
    )
    .await
    .expect("spawn responder a");
    let (addr_b, handle_b) = spawn_probe_responder(
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
        "mach_b".to_string(),
        key.to_string(),
        stop_rx.clone(),
    )
    .await
    .expect("spawn responder b");

    let SocketAddr::V4(target_a) = addr_a else {
        unreachable!()
    };
    let SocketAddr::V4(target_b) = addr_b else {
        unreachable!()
    };

    // Mutual verification succeeds with matching key and self_id.
    assert!(
        probe_peer_once(
            Ipv4Addr::LOCALHOST,
            target_b,
            "mach_b",
            key,
            Duration::from_millis(500)
        )
        .await
    );
    assert!(
        probe_peer_once(
            Ipv4Addr::LOCALHOST,
            target_a,
            "mach_a",
            key,
            Duration::from_millis(500)
        )
        .await
    );

    // Wrong key -> false.
    assert!(
        !probe_peer_once(
            Ipv4Addr::LOCALHOST,
            target_b,
            "mach_b",
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            Duration::from_millis(200)
        )
        .await
    );

    // Wrong self_id -> false.
    assert!(
        !probe_peer_once(
            Ipv4Addr::LOCALHOST,
            target_b,
            "wrong_id",
            key,
            Duration::from_millis(200)
        )
        .await
    );

    // Reply from a different source address/port -> false.
    let spoof_target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(spoof_target_v4) = spoof_target.local_addr().unwrap() else {
        unreachable!()
    };
    let other_sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let key_owned = key.to_string();
    let spoof_task = tokio::spawn(async move {
        let mut buf = [0u8; 256];
        if let Ok((n, src)) = spoof_target.recv_from(&mut buf).await
            && let Ok(msg) = std::str::from_utf8(&buf[..n])
            && let Some(nonce) = msg.trim().strip_prefix("KDP1 ")
        {
            let tag = compute_probe_hmac(&key_owned, nonce, "mach_spoof");
            let reply = format!("KDR1 {nonce} mach_spoof {tag}");
            // Send valid HMAC reply from a DIFFERENT source socket!
            let _ = other_sender.send_to(reply.as_bytes(), src).await;
        }
    });
    assert!(
        !probe_peer_once(
            Ipv4Addr::LOCALHOST,
            spoof_target_v4,
            "mach_spoof",
            key,
            Duration::from_millis(250)
        )
        .await
    );
    let _ = spoof_task.await;

    let _ = stop_tx.send(true);
    let _ = handle_a.await;
    let _ = handle_b.await;
}

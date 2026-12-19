use super::*;
use kindling_testkit::catalog::peer_routes;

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
    let local = Ipv4Addr::new(192, 168, 1, 21);
    let net = Ipv4Addr::new(192, 168, 1, 10);
    assert!(ipv4_in_cidr(local, net, 24));
    assert!(!ipv4_in_cidr(Ipv4Addr::new(192, 168, 2, 21), net, 24));
    assert!(is_local_ip(local, &ifaces));
    assert!(!is_local_ip(Ipv4Addr::new(203, 0, 113, 5), &ifaces));
    let spec = peer_routes();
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

    let ip = Ipv4Addr::LOCALHOST;
    let bind = SocketAddr::V4(SocketAddrV4::new(ip, 0));
    let spawn = |id: &str| spawn_probe_responder(bind, id.into(), key.into(), stop_rx.clone());
    let (SocketAddr::V4(a), handle_a) = spawn("mach_a").await.unwrap() else {
        unreachable!()
    };
    let (SocketAddr::V4(b), handle_b) = spawn("mach_b").await.unwrap() else {
        unreachable!()
    };
    let wrong = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    for (target, id, secret, ms, want) in [
        (b, "mach_b", key, 500, true),
        (a, "mach_a", key, 500, true),
        (b, "mach_b", wrong, 200, false),
        (b, "wrong_id", key, 200, false),
    ] {
        let got = probe_peer_once(ip, target, id, secret, Duration::from_millis(ms)).await;
        assert_eq!(got, want, "{id}");
    }
    let (target, task) = kindling_testkit::catalog::spoof_peer(move |nonce| {
        let tag = compute_probe_hmac(key, nonce, "mach_spoof");
        format!("KDR1 {nonce} mach_spoof {tag}")
    })
    .await;
    let timeout = Duration::from_millis(250);
    assert!(!probe_peer_once(ip, target, "mach_spoof", key, timeout).await);
    let _ = task.await;
    let _ = stop_tx.send(true);
    let _ = handle_a.await;
    let _ = handle_b.await;
}

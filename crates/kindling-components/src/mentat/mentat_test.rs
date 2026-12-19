use super::*;

fn sample_ifaces() -> Vec<Interface> {
    vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 1, 10), 24)],
        default_route: true,
        rdma: vec![],
    }]
}

#[test]
fn network_is_validated() {
    let ifaces = sample_ifaces();

    // Reject 0.0.0.0 unconditionally.
    let zero = DesiredMentat {
        version: "0.28.0".to_string(),
        bind: "0.0.0.0".to_string(),
        port: 6379,
        http_port: None,
        universe: None,
        peers: vec![],
        secret: "test-secret".to_string(),
    };
    assert!(validate_mentat_network(&zero, &ifaces, true).is_err());

    // Reject public / non-local IP.
    let public = DesiredMentat {
        bind: "8.8.8.8".to_string(),
        ..zero.clone()
    };
    assert!(validate_mentat_network(&public, &ifaces, true).is_err());

    // Reject a subnet IP that isn't this host's.
    let other_host = DesiredMentat {
        bind: "192.168.1.99".to_string(),
        ..zero.clone()
    };
    assert!(validate_mentat_network(&other_host, &ifaces, true).is_err());

    // Reject loopback when allow_loopback is false, allow when true.
    let loopback = DesiredMentat {
        bind: "127.0.0.1".to_string(),
        ..zero.clone()
    };
    assert!(validate_mentat_network(&loopback, &ifaces, false).is_err());
    assert!(validate_mentat_network(&loopback, &ifaces, true).is_ok());

    // Accept valid local interface IP and drop off-network peers.
    let valid = DesiredMentat {
        bind: "192.168.1.10".to_string(),
        peers: vec![
            "192.168.1.20:6379".to_string(),
            "192.168.1.21".to_string(),
            "10.99.0.5:6379".to_string(),
            "8.8.8.8:6379".to_string(),
            "0.0.0.0:6379".to_string(),
            "not-a-peer".to_string(),
        ],
        ..zero
    };
    let res = validate_mentat_network(&valid, &ifaces, false).unwrap();
    assert_eq!(res.bind, Ipv4Addr::new(192, 168, 1, 10));
    assert_eq!(res.port, 6379);
    assert_eq!(res.http_port, 6380);
    assert_eq!(
        res.peers,
        vec![
            "192.168.1.20:6379".to_string(),
            "192.168.1.21:6379".to_string(),
        ]
    );
}

#[test]
fn args_omit_secret() {
    let args = build_mentatd_daemon_args(
        Ipv4Addr::new(192, 168, 1, 10),
        6379,
        6380,
        Path::new("/tmp/head.json"),
        &["192.168.1.20:6379".to_string()],
    );
    assert_eq!(
        args,
        vec![
            "daemon",
            "--port",
            "6379",
            "--http-port",
            "6380",
            "--node-ip",
            "192.168.1.10",
            "--head-json",
            "/tmp/head.json",
            "--peers",
            "192.168.1.20:6379",
        ]
    );
}

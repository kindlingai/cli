use super::*;
use kindling_testkit::catalog::mentat_network;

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

    for (bind, allow, want) in [
        ("0.0.0.0", true, false),
        ("8.8.8.8", true, false),
        ("192.168.1.99", true, false),
        ("127.0.0.1", false, false),
        ("127.0.0.1", true, true),
    ] {
        let spec = mentat_network(bind, &[]);
        assert_eq!(
            validate_mentat_network(&spec, &ifaces, allow).is_ok(),
            want,
            "{bind}"
        );
    }
    let valid = mentat_network(
        "192.168.1.10",
        &[
            "192.168.1.20:6379",
            "192.168.1.21",
            "10.99.0.5:6379",
            "8.8.8.8:6379",
            "0.0.0.0:6379",
            "not-a-peer",
        ],
    );
    let res = validate_mentat_network(&valid, &ifaces, false).unwrap();
    assert_eq!(res.bind, Ipv4Addr::new(192, 168, 1, 10));
    assert_eq!(res.port, 6379);
    assert_eq!(res.http_port, 6380);
    assert_eq!(res.peers, ["192.168.1.20:6379", "192.168.1.21:6379"]);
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
    let expected = "daemon --port 6379 --http-port 6380 --node-ip 192.168.1.10 \
                    --head-json /tmp/head.json --peers 192.168.1.20:6379";
    assert_eq!(args, expected.split_whitespace().collect::<Vec<_>>());
}

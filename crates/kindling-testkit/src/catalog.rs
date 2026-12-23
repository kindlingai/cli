use kindling_core::proto::{DesiredInstance, InstanceKnobs, RouterRoute, RouterSpec};
fn sample_instance(id: &str, gated: bool, hf: &str, extra: Option<&str>) -> DesiredInstance {
    let extra_block = match extra {
        Some(e) => format!("\n[weights.extra]\ndraft = \"{e}\"\n"),
        None => String::new(),
    };
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq: 1,
        catalog_id: "cat1".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated,
        recipe_toml: format!(
            "name = \"test\"\n[weights]\nhf = \"{hf}\"{extra_block}\n[serve]\ntask = \"generate\"\n"
        ),
        recipe_json: None,
        budget_bytes: 1 << 30,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    }
}

pub fn catalog_pair() -> (Vec<DesiredInstance>, &'static str, &'static str) {
    let rev1 = "0123456789abcdef0123456789abcdef01234567";
    let rev2 = "fedcba9876543210fedcba9876543210fedcba98";
    let rev3 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    let instances = vec![
        sample_instance(
            "inst00000001",
            false,
            &format!("Qwen/Qwen3-0.6B@{rev1}"),
            Some(&format!("Qwen/Qwen3-Draft@{rev2}")),
        ),
        sample_instance(
            "inst00000002",
            true,
            &format!("meta-llama/Gated-Model@{rev3}"),
            None,
        ),
    ];
    (instances, rev1, rev2)
}
pub fn magnet_instances() -> ([DesiredInstance; 3], &'static str, String, String, String) {
    let rev1 = "0123456789abcdef0123456789abcdef01234567";
    let rev2 = "fedcba9876543210fedcba9876543210fedcba98";
    let v2 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let v1 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let dual_magnet = format!("magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}");
    let p2p_only_magnet = format!("magnet:?xt=urn:btmh:1220{v2}");
    let gated_magnet = format!("magnet:?xt=urn:btih:{v1}");

    let dual_inst = DesiredInstance {
        instance_id: "inst00000010".to_string(),
        start_seq: 1,
        catalog_id: "dual".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual-model@{rev1}\"\nmagnet = \"{dual_magnet}\"\n[serve]\ntask = \"generate\"\n"
        ),
        recipe_json: None,
        budget_bytes: 1 << 30,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let p2p_only_inst = DesiredInstance {
        instance_id: "inst00000011".to_string(),
        start_seq: 1,
        catalog_id: "p2p-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"glm-5.3-exlr8\"\n[weights]\nmagnet = \"{p2p_only_magnet}\"\nrevision = \"abc1234\"\n[serve]\ntask = \"generate\"\n"
        ),
        recipe_json: None,
        budget_bytes: 1 << 30,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let gated_inst = DesiredInstance {
        instance_id: "inst00000012".to_string(),
        start_seq: 1,
        catalog_id: "gated".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: true,
        recipe_toml: format!(
            "name = \"gated\"\n[weights]\nhf = \"meta-llama/Gated@{rev2}\"\nmagnet = \"{gated_magnet}\"\n[serve]\ntask = \"generate\"\n"
        ),
        recipe_json: None,
        budget_bytes: 1 << 30,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };

    (
        [dual_inst, p2p_only_inst, gated_inst],
        rev1,
        dual_magnet,
        p2p_only_magnet,
        gated_magnet,
    )
}

pub fn peer_routes() -> RouterSpec {
    let route = |model: &str, addr: &str, machine: &str| RouterRoute {
        model: model.into(),
        workload: "llm".into(),
        realtime: false,
        speech: false,
        addr: addr.into(),
        machine_id: machine.into(),
    };
    RouterSpec {
        key: "kdf_secret".into(),
        routes: vec![
            route("local-peer", "192.168.1.21:8080", "m1"),
            route("public-peer", "203.0.113.5:8080", "m2"),
            route("loopback-peer", "127.0.0.1:8080", "m3"),
        ],
    }
}

pub fn mentat_network(bind: &str, peers: &[&str]) -> kindling_core::proto::DesiredMentat {
    kindling_core::proto::DesiredMentat {
        version: "0.28.0".into(),
        bind: bind.into(),
        port: 6379,
        http_port: None,
        universe: None,
        peers: peers.iter().map(|s| s.to_string()).collect(),
        secret: "test-secret".into(),
    }
}

pub async fn spoof_peer(
    reply: impl FnOnce(&str) -> String + Send + 'static,
) -> (std::net::SocketAddrV4, tokio::task::JoinHandle<()>) {
    use tokio::net::UdpSocket;
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(addr) = target.local_addr().unwrap() else {
        unreachable!()
    };
    let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let task = tokio::spawn(async move {
        let mut buf = [0u8; 256];
        if let Ok((n, src)) = target.recv_from(&mut buf).await
            && let Ok(msg) = std::str::from_utf8(&buf[..n])
            && let Some(nonce) = msg.trim().strip_prefix("KDP1 ")
        {
            let _ = sender.send_to(reply(nonce).as_bytes(), src).await;
        }
    });
    (addr, task)
}

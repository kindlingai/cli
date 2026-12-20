use kindling_components::net::Interface;
use kindling_core::{
    metrics::MetricsStore,
    proto::{ClusterSpec, DesiredState, InstanceReason, InstanceState},
};
use kindling_local::paths::{InstallMode, Paths};
use kindling_runtime::supervisor::validate_cluster_spec;
use kindling_testkit::{
    cluster::{make_instance, supervisor},
    fake_tesserax_bin, temp_state_dir,
};
use std::{fs, net::Ipv4Addr};
#[test]
fn validates_cluster_spec() {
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

#[cfg(unix)]
#[test]
fn gates_mentat_flags() {
    assert!(!tesserax_supports_mentat("0.6.11"));
    assert!(tesserax_supports_mentat("0.6.12"));
    assert!(tesserax_supports_mentat("v0.6.12"));
    assert!(tesserax_supports_mentat("0.7.0"));
    assert!(!tesserax_supports_mentat("not-a-version"));
    let cluster = mesh_cluster();
    use kindling_core::proto::MentatClusterSpec;
    use kindling_runtime::guard::{
        append_cluster_flags, tesserax_supports_mentat, use_mentat_cluster,
    };
    use kindling_testkit::mentat::mesh_cluster;
    use kindling_testkit::mentat::{cmd_args, mock_lan_ifaces};
    let address = Some("127.0.0.1:6379");
    let args = |host, version| {
        let mut cmd = tokio::process::Command::new("tesserax");
        append_cluster_flags(&mut cmd, &cluster, host, version);
        cmd_args(&cmd)
    };
    assert!(use_mentat_cluster(&cluster, address, "0.6.12").is_some());
    let native = args(address, "0.6.12");
    let expected = "--mentat 127.0.0.1:6379 --group qwen-cluster --ranks 2 --head 192.168.1.10 --mentat-shape ring --peer-port 29510";
    assert_eq!(native, expected.split_whitespace().collect::<Vec<_>>());
    for flag in ["--rank", "--peers", "--verbs"] {
        assert!(!native.iter().any(|arg| arg == flag));
    }

    assert!(use_mentat_cluster(&cluster, address, "0.6.11").is_none());
    let old = args(address, "0.6.11");
    let expected = "--rank 0 --peers 127.0.0.1:29500,127.0.0.1:29501 --verbs mlx5_0";
    assert_eq!(old, expected.split_whitespace().collect::<Vec<_>>());
    assert!(!old.iter().any(|arg| arg == "--mentat"));
    assert_eq!(args(None, "0.6.12"), old);

    let ifaces = mock_lan_ifaces();
    for (group, ranks, shape, valid) in
        [("glm-2x", 2, "mesh", true), ("bad-ring", 5, "ring", false)]
    {
        let spec = ClusterSpec {
            run_id: "run000000002".into(),
            rank: 0,
            peers: vec![],
            verbs: vec![],
            launch_at: None,
            mentat: Some(MentatClusterSpec {
                group: group.into(),
                ranks,
                head: None,
                shape: Some(shape.into()),
                peer_port: None,
            }),
        };
        assert_eq!(
            validate_cluster_spec(&spec, &ifaces).is_ok(),
            valid,
            "{group}"
        );
    }
}

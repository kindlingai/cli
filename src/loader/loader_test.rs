use super::*;
use crate::proto::InstanceKnobs;
use std::net::Ipv4Addr;

#[test]
fn listen_per_os() {
    let args = build_loader_serve_args(
        Path::new("store"),
        Path::new("catalog.toml"),
        Path::new("selection.toml"),
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, DEFAULT_LOADER_PORT),
        &[],
        None,
        Some(DEFAULT_LOADER_MIN_FREE),
        &LoaderP2pOptions::default(),
    );
    let i = args.iter().position(|a| a == "--local-listen").unwrap();
    let want = if cfg!(windows) {
        "127.0.0.1:7763"
    } else {
        "unix:model-loader.sock"
    };
    assert_eq!(args[i + 1], want);
    assert!(
        args.windows(2)
            .any(|w| w == ["--selection", "selection.toml"])
    );
    assert!(
        args.windows(2)
            .any(|w| w == ["--min-free", DEFAULT_LOADER_MIN_FREE])
    );
    assert!(!args.iter().any(|a| a == "--no-p2p"));
    assert!(!args.iter().any(|a| a == "--p2p-seed"));
}

#[test]
fn min_free_version_gate() {
    assert!(!loader_supports_min_free("0.2.2"));
    assert!(!loader_supports_min_free("0.3.0"));
    assert!(loader_supports_min_free("0.3.1"));
    assert!(loader_supports_min_free("v0.3.7"));
    assert!(!loader_supports_min_free("not-a-version"));
}

#[test]
fn args_propagate_p2p() {
    let listen = SocketAddrV4::new(Ipv4Addr::LOCALHOST, DEFAULT_LOADER_PORT);

    // Default: peer-to-peer on, seeding off -> neither flag emitted.
    let default_args = build_loader_serve_args(
        Path::new("store"),
        Path::new("catalog.toml"),
        Path::new("selection.toml"),
        listen,
        &[],
        None,
        None,
        &LoaderP2pOptions::default(),
    );
    assert!(!default_args.contains(&"--no-p2p".to_string()));
    assert!(!default_args.contains(&"--p2p-seed".to_string()));
    assert!(!default_args.contains(&"--p2p-rate".to_string()));
    assert!(!default_args.contains(&"--p2p-seed-rate".to_string()));
    assert!(!default_args.contains(&"--p2p-port-map".to_string()));
    assert!(!default_args.contains(&"--p2p-port".to_string()));
    assert!(!default_args.contains(&"--min-free".to_string()));

    // Disabled peer-to-peer -> --no-p2p emitted.
    let no_p2p_args = build_loader_serve_args(
        Path::new("store"),
        Path::new("catalog.toml"),
        Path::new("selection.toml"),
        listen,
        &[],
        None,
        None,
        &LoaderP2pOptions {
            p2p: Some(false),
            ..Default::default()
        },
    );
    assert!(no_p2p_args.contains(&"--no-p2p".to_string()));
    assert!(!no_p2p_args.contains(&"--p2p-seed".to_string()));

    // Seeding + rate limits + port mapping + custom port.
    let full_args = build_loader_serve_args(
        Path::new("store"),
        Path::new("catalog.toml"),
        Path::new("selection.toml"),
        listen,
        &[],
        None,
        Some("5G"),
        &LoaderP2pOptions {
            p2p: Some(true),
            p2p_seed: Some(true),
            p2p_rate: Some("50M".to_string()),
            p2p_seed_rate: Some("10M".to_string()),
            p2p_port_map: Some(true),
            p2p_port: Some(6881),
        },
    );
    assert!(!full_args.contains(&"--no-p2p".to_string()));
    assert!(full_args.contains(&"--p2p-seed".to_string()));
    assert!(full_args.contains(&"--p2p-port-map".to_string()));
    let rate_idx = full_args.iter().position(|a| a == "--p2p-rate").unwrap();
    assert_eq!(full_args[rate_idx + 1], "50M");
    let seed_rate_idx = full_args
        .iter()
        .position(|a| a == "--p2p-seed-rate")
        .unwrap();
    assert_eq!(full_args[seed_rate_idx + 1], "10M");
    let port_idx = full_args.iter().position(|a| a == "--p2p-port").unwrap();
    assert_eq!(full_args[port_idx + 1], "6881");
}

#[test]
fn bearer_needs_token() {
    assert!(!local_request("GET", "/catalog", None).contains("Authorization"));
    assert!(
        local_request("GET", "/catalog", Some("tok"))
            .contains("Authorization: Bearer tok\r\nConnection: close\r\n\r\n")
    );
}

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
        budget_bytes: 1 << 30,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    }
}

#[test]
fn catalog_matches_schema() {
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

    let catalog = build_catalog(&instances);
    assert_eq!(catalog.models.len(), 2);
    assert_eq!(catalog.models[0].name, "Qwen--Qwen3-0.6B");
    assert_eq!(catalog.models[0].revision, rev1);
    assert_eq!(
        catalog.models[0].source.kind.as_deref(),
        Some("huggingface")
    );
    assert_eq!(
        catalog.models[0].source.repo.as_deref(),
        Some("Qwen/Qwen3-0.6B")
    );
    assert_eq!(catalog.models[0].source.magnet, None);

    assert_eq!(catalog.models[1].name, "Qwen--Qwen3-Draft");
    assert_eq!(catalog.models[1].revision, rev2);

    let rendered = render_catalog_toml(&catalog).unwrap();
    let reparsed: LoaderCatalog = toml::from_str(&rendered).unwrap();
    assert_eq!(reparsed, catalog);
    assert!(!rendered.contains("meta-llama"));
}

#[test]
fn catalog_includes_magnets() {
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
        budget_bytes: 1 << 30,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };

    let catalog = build_catalog(&[dual_inst, p2p_only_inst, gated_inst]);
    assert_eq!(catalog.models.len(), 2);

    let p2p = catalog
        .models
        .iter()
        .find(|m| m.name == "glm-5.3-exlr8")
        .expect("p2p-only model");
    assert_eq!(p2p.revision, "abc1234");
    assert_eq!(p2p.source.kind, None);
    assert_eq!(p2p.source.repo, None);
    assert_eq!(p2p.source.magnet.as_deref(), Some(p2p_only_magnet.as_str()));

    let dual = catalog
        .models
        .iter()
        .find(|m| m.name == "kindlingai--dual-model")
        .expect("dual-source model");
    assert_eq!(dual.revision, rev1);
    assert_eq!(dual.source.kind.as_deref(), Some("huggingface"));
    assert_eq!(dual.source.repo.as_deref(), Some("kindlingai/dual-model"));
    assert_eq!(dual.source.magnet.as_deref(), Some(dual_magnet.as_str()));

    let rendered = render_catalog_toml(&catalog).unwrap();
    assert!(!rendered.contains("meta-llama"));
    assert!(!rendered.contains(&gated_magnet));
    let reparsed: LoaderCatalog = toml::from_str(&rendered).unwrap();
    assert_eq!(reparsed, catalog);
}

#[test]
fn rejects_off_network() {
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 1, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];

    let spec = DesiredModelLoader {
        version: "0.2.0".to_string(),
        listen: "192.168.1.10:7762".to_string(),
        peers: vec![
            "192.168.1.20:7762".to_string(),
            "10.99.0.5:7762".to_string(),
            "8.8.8.8:7762".to_string(),
            "not-an-addr".to_string(),
        ],
        ..Default::default()
    };
    let (listen, peers) = validate_loader_network(&spec, &ifaces, false).unwrap();
    assert_eq!(listen.to_string(), "192.168.1.10:7762");
    assert_eq!(peers, vec!["192.168.1.20:7762".to_string()]);

    let bad_listen = DesiredModelLoader {
        version: "0.2.0".to_string(),
        listen: "8.8.8.8:7762".to_string(),
        peers: vec![],
        ..Default::default()
    };
    assert!(validate_loader_network(&bad_listen, &ifaces, false).is_err());
}

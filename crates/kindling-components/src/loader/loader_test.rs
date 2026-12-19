use super::*;
use kindling_testkit::catalog::{catalog_pair, magnet_instances};
use std::net::Ipv4Addr;
fn args(min: Option<&str>, opts: LoaderP2pOptions) -> Vec<String> {
    build_loader_serve_args(
        Path::new("store"),
        Path::new("catalog.toml"),
        Path::new("selection.toml"),
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, DEFAULT_LOADER_PORT),
        &[],
        None,
        min,
        &opts,
    )
}
#[test]
fn listen_per_os() {
    let args = args(Some(DEFAULT_LOADER_MIN_FREE), Default::default());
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
fn min_free_gate() {
    assert!(!loader_supports_min_free("0.2.2"));
    assert!(!loader_supports_min_free("0.3.0"));
    assert!(loader_supports_min_free("0.3.1"));
    assert!(loader_supports_min_free("v0.3.7"));
    assert!(!loader_supports_min_free("not-a-version"));
}

#[test]
fn args_propagate_p2p() {
    let defaults = args(None, Default::default());
    for flag in [
        "--no-p2p",
        "--p2p-seed",
        "--p2p-rate",
        "--p2p-seed-rate",
        "--p2p-port-map",
        "--p2p-port",
        "--min-free",
    ] {
        assert!(!defaults.iter().any(|a| a == flag), "{flag}");
    }
    let disabled = args(
        None,
        LoaderP2pOptions {
            p2p: Some(false),
            ..Default::default()
        },
    );
    assert!(disabled.iter().any(|a| a == "--no-p2p"));
    assert!(!disabled.iter().any(|a| a == "--p2p-seed"));
    let full = args(
        Some("5G"),
        LoaderP2pOptions {
            p2p: Some(true),
            p2p_seed: Some(true),
            p2p_rate: Some("50M".into()),
            p2p_seed_rate: Some("10M".into()),
            p2p_port_map: Some(true),
            p2p_port: Some(6881),
        },
    );
    assert!(!full.iter().any(|a| a == "--no-p2p"));
    assert!(full.iter().any(|a| a == "--p2p-seed"));
    assert!(full.iter().any(|a| a == "--p2p-port-map"));
    for (flag, value) in [
        ("--p2p-rate", "50M"),
        ("--p2p-seed-rate", "10M"),
        ("--p2p-port", "6881"),
    ] {
        let index = full.iter().position(|a| a == flag).unwrap();
        assert_eq!(full[index + 1], value);
    }
}
#[test]
fn bearer_needs_token() {
    assert!(!local_request("GET", "/catalog", None).contains("Authorization"));
    assert!(
        local_request("GET", "/catalog", Some("tok"))
            .contains("Authorization: Bearer tok\r\nConnection: close\r\n\r\n")
    );
}

#[test]
fn catalog_matches_schema() {
    let (instances, rev1, rev2) = catalog_pair();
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
    let (instances, rev1, dual_magnet, p2p_only_magnet, gated_magnet) = magnet_instances();
    let catalog = build_catalog(&instances);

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

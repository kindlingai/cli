use super::*;

#[test]
fn default_headroom_reserve() {
    for gib in [0, 2, 4, 8, 16, 24, 32, 96] {
        assert_eq!(default_headroom_bytes(gib * GIB, false), 0);
    }
    assert_eq!(default_headroom_bytes(0, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(2 * GIB, true), GIB);
    assert_eq!(default_headroom_bytes(4 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(8 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(16 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(128 * GIB, true), 2 * GIB);
}

#[test]
fn p2p_fields_compatible() {
    let legacy_settings: DesiredSettings = serde_json::from_str(
        r#"{"bind":"127.0.0.1","port":8080,"headroom_bytes":0,"auto_update":true}"#,
    )
    .unwrap();
    assert_eq!(legacy_settings.p2p.p2p, None);
    assert_eq!(legacy_settings.p2p.p2p_seed, None);
    assert!(legacy_settings.p2p.p2p_enabled());
    assert!(!legacy_settings.p2p.p2p_seed_enabled());

    let canonical = r#"{"bind":"127.0.0.1","port":8080,"headroom_bytes":0,"auto_update":true,"realtime":false,"playground":false}"#;
    assert_eq!(serde_json::to_string(&legacy_settings).unwrap(), canonical);
    let explicit = r#"{"bind":"127.0.0.1","port":8080,"headroom_bytes":0,"auto_update":true,"realtime":false,"playground":false,"p2p":false,"p2p_seed":true}"#;
    for raw in [canonical, explicit] {
        let settings: DesiredSettings = serde_json::from_str(raw).unwrap();
        assert_eq!(serde_json::to_string(&settings).unwrap(), raw);
    }

    let legacy_loader: DesiredModelLoader =
        serde_json::from_str(r#"{"version":"0.2.2","listen":"192.168.1.10:7762","peers":[]}"#)
            .unwrap();
    assert_eq!(legacy_loader.p2p, None);
    assert_eq!(legacy_loader.p2p_seed, None);
    assert_eq!(legacy_loader.p2p_rate, None);
    assert_eq!(legacy_loader.p2p_seed_rate, None);
    assert_eq!(legacy_loader.p2p_port_map, None);
    assert_eq!(legacy_loader.p2p_port, None);
}

#[test]
fn lend_contract_examples() {
    let status = serde_json::from_str::<serde_json::Value>(r#"{
"lend": {"enabled": true,
         "sessions": [{"id": "ls_…", "state": "running", "reason": null, "host_key": "ssh-ed25519 AAAA…"}]}
        }"#).unwrap();
    let report: LendStatus = serde_json::from_value(status["lend"].clone()).unwrap();
    assert_eq!(report.sessions[0].state, LendSessionState::Running);
    assert_eq!(serde_json::to_value(report).unwrap(), status["lend"]);

    let desired = serde_json::from_str::<serde_json::Value>(r#"{
"lend": {"relay_url": "wss://lend.kindlingai.dev/agent",
         "relay_public_key": "ssh-ed25519 AAAA…",
         "sessions": [{"id": "ls_…", "label": "spark-4-k3x9qa", "image": "ghcr.io/kindlingai/lend:cuda",
                       "memory_bytes": 34359738368, "expires_at": 1766200000, "token": "<hex>",
                       "evict": null}]}
        }"#).unwrap();
    let plan: DesiredLend = serde_json::from_value(desired["lend"].clone()).unwrap();
    assert_eq!(serde_json::to_value(plan).unwrap(), desired["lend"]);
}

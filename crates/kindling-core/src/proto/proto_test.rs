use super::*;
use kindling_testkit::surface::*;

#[test]
fn default_headroom_reserve() {
    for gib in [0, 2, 4, 8, 16, 24, 32, 96] {
        assert_eq!(default_headroom_bytes(gib * GIB, false), 0);
    }
    for gib in [0, 4, 8, 16, 25, 128] {
        assert_eq!(default_headroom_bytes(gib * GIB, true), 2 * GIB);
    }
    assert_eq!(default_headroom_bytes(2 * GIB, true), GIB);
    let m5_device = (11.8 * GIB as f64).round() as u64;
    assert_eq!(default_headroom_bytes(m5_device, true), 2 * GIB);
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
    let status = serde_json::from_str::<serde_json::Value>(LEND_STATUS).unwrap();
    let report: LendStatus = serde_json::from_value(status["lend"].clone()).unwrap();
    assert_eq!(report.sessions[0].state, LendSessionState::Running);
    assert_eq!(serde_json::to_value(report).unwrap(), status["lend"]);

    let desired = serde_json::from_str::<serde_json::Value>(LEND_DESIRED).unwrap();
    let plan: DesiredLend = serde_json::from_value(desired["lend"].clone()).unwrap();
    assert_eq!(serde_json::to_value(plan).unwrap(), desired["lend"]);
}

#[cfg(unix)]
#[test]
fn disk_defaults() {
    // Accept zero, omitted, or null disk_bytes.
    let base_inst = serde_json::json!({
        "instance_id": "aaaa66660001",
        "start_seq": 1,
        "catalog_id": "gated-auto",
        "revision": 1,
        "workload": "llm",
        "recipe_toml": kindling_testkit::guard::make_recipe("gated-auto", "gated-auto"),
        "budget_bytes": 2 * GIB
    });
    for disk in [
        None,
        Some(serde_json::Value::Null),
        Some(serde_json::json!(0)),
    ] {
        let mut instance = base_inst.clone();
        if let Some(value) = disk {
            instance["disk_bytes"] = value;
        }
        let decoded: DesiredInstance = serde_json::from_value(instance).unwrap();
        assert_eq!(decoded.disk_bytes, 0);
    }
}

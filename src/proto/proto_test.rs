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
    assert_eq!(legacy_settings.p2p, None);
    assert_eq!(legacy_settings.p2p_seed, None);
    assert!(legacy_settings.p2p_enabled());
    assert!(!legacy_settings.p2p_seed_enabled());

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

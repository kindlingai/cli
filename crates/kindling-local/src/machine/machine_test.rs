use super::*;
use kindling_testkit::host::environment;
use kindling_testkit::temp_state_dir as temp_root;
use std::fs;

#[test]
fn env_propagates_p2p() {
    let root = temp_root("p2p-env");
    let paths = Paths::with_root(root.clone(), crate::paths::InstallMode::User);
    let envs_of = |p2p: P2pEnv| {
        let mut cmd = Command::new("tesserax");
        apply_tesserax_env(&mut cmd, &paths, None, None, p2p);
        environment(cmd.as_std())
    };
    let policy = |p2p, p2p_seed| P2pEnv { p2p, p2p_seed };
    let disabled = policy(false, false);
    let seeding = policy(true, true);
    for (policy, no_p2p, seed) in [
        (P2pEnv::default(), None, None),
        (disabled, Some("1"), None),
        (seeding, None, Some("1")),
    ] {
        let env = envs_of(policy);
        let value = |key: &str| env.get(key).and_then(|v| v.to_str());
        assert_eq!(value("TESSERA_NO_P2P"), no_p2p, "{policy:?}");
        assert_eq!(value("TESSERA_P2P_SEED"), seed, "{policy:?}");
    }

    paths.ensure_layout().unwrap();
    let mut cfg = crate::local_state::LocalConfig::default();
    cfg.settings.p2p.p2p = Some(false);
    cfg.settings.p2p.p2p_seed = Some(true);
    crate::local_state::save_local_config(&paths, &cfg).unwrap();
    assert_eq!(
        p2p_env_from_paths(&paths, false, false),
        policy(false, true)
    );
    assert_eq!(p2p_env_from_paths(&paths, true, false), disabled);

    let _ = fs::remove_dir_all(&root);
}

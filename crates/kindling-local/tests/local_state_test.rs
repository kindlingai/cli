use kindling_core::{proto::GIB, recipe::validate_recipe};
use kindling_local::local_state::*;
use kindling_testkit::local::*;
use std::fs;

#[test]
fn toml_round_trips() {
    let (dir, paths) = temp_paths("roundtrip");
    assert!(load_local_config(&paths).unwrap().is_none());
    assert!(!is_linked(&paths));

    let (mut cfg, mut alpha, beta) = config_pair();
    alpha.min_tesserax = Some("0.8.13".to_string());
    let inst1 = cfg.upsert_instance(alpha);
    assert_eq!(inst1.id, "aaaa1111bbbb");
    let inst2 = cfg.upsert_instance(beta);
    assert_eq!(inst2.id, "cccc2222dddd");

    save_local_config(&paths, &cfg).unwrap();
    let reloaded = load_local_config(&paths).unwrap().unwrap();
    assert_eq!(reloaded, cfg);
    assert_eq!(
        reloaded.instances[0].min_tesserax.as_deref(),
        Some("0.8.13")
    );

    let desired = reloaded.to_desired_state(64 * GIB, true);
    assert_eq!(desired.settings.bind, "0.0.0.0");
    assert_eq!(desired.settings.port, 9090);
    assert_eq!(desired.settings.headroom_bytes, 4 * GIB);
    assert!(!desired.settings.auto_update);
    assert_eq!(desired.instances.len(), 2);

    // inst1's need stays unknown (0). It preserves min_tesserax.
    assert_eq!(desired.instances[0].instance_id, "aaaa1111bbbb");
    assert_eq!(desired.instances[0].budget_bytes, 0);
    assert_eq!(desired.instances[0].min_tesserax.as_deref(), Some("0.8.13"));
    assert_eq!(
        desired.instances[0].knobs.served_model_name.as_deref(),
        Some("alpha")
    );
    // inst2 keeps its explicit 20 GiB budget.
    assert_eq!(desired.instances[1].instance_id, "cccc2222dddd");
    assert_eq!(desired.instances[1].budget_bytes, 20 * GIB);
    assert!(desired.instances[1].gated);

    // Upserting same model name bumps start_seq and keeps id.
    let updated = cfg.upsert_instance(LocalInstance {
        model_name: "ALPHA".to_string(),
        recipe_source: Some("alpha-1x-spark".to_string()),
        disk_bytes: 1024,
        ..instance(&generate_instance_id(), "alpha", "llm")
    });
    assert_eq!(updated.id, "aaaa1111bbbb");
    assert_eq!(updated.start_seq, 2);
    assert_eq!(cfg.instances.len(), 2);

    // Removing by prefix, model name, and clear_instances.
    let removed = cfg.remove_matching("aaaa").unwrap();
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].id, "aaaa1111bbbb");
    assert_eq!(cfg.instances.len(), 1);

    let removed_by_source = cfg.remove_matching("beta-1x-spark").unwrap();
    assert_eq!(removed_by_source.len(), 1);
    assert!(cfg.instances.is_empty());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn synthesized_recipe_validates() {
    let spec = "kindlingai/demo-model@0123456789abcdef0123456789abcdef01234567";
    let (name, json) = synthesize_hf_recipe(spec, None).unwrap();
    assert_eq!(name, "demo-model");
    assert!(json.trim_start().starts_with('{'));
    let validated = validate_recipe(&json).unwrap();
    assert_eq!(validated.repos, vec!["kindlingai/demo-model".to_string()]);
    assert_eq!(validated.served_model_name.as_deref(), Some("demo-model"));
    assert_eq!(recipe_workload(&json, None).unwrap(), "llm");
    let toml = recipe_as_toml(&json).unwrap();
    assert_eq!(validate_recipe(&toml).unwrap().repos, validated.repos);
}

#[test]
fn old_toml_loads() {
    let (dir, paths) = temp_paths("old-local");
    let old = r#"
[[instances]]
id = "aaaa1111bbbb"
model_name = "demo"
recipe_toml = "name = \"demo\"\n[weights]\nhf = \"kindlingai/demo@0123456789abcdef0123456789abcdef01234567\"\n"
"#;
    fs::write(paths.local_state_file(), old).unwrap();
    let cfg = load_local_config(&paths).unwrap().unwrap();
    assert_eq!(cfg.instances[0].recipe_json, None);
    let desired = cfg.to_desired_state(64 * GIB, true);
    assert_eq!(desired.instances[0].recipe_json, None);
    assert!(!desired.instances[0].recipe_toml.is_empty());

    // JSON beside TOML, and JSON alone, survive a save.
    let mut both = cfg;
    both.instances[0].recipe_json = Some("{\"schema\":\"2.0.1\"}".into());
    save_local_config(&paths, &both).unwrap();
    assert_eq!(load_local_config(&paths).unwrap().unwrap(), both);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn workload_follows_task() {
    let toml = "[serve]\ntask = \"embed\"\n\n[profile.big.serve]\ntask = \"generate\"\n\n[profile.small]\nabout = \"x\"\n";
    assert_eq!(recipe_workload(toml, None).unwrap(), "embed");
    assert_eq!(recipe_workload(toml, Some("small")).unwrap(), "embed");
    assert_eq!(recipe_workload(toml, Some("big")).unwrap(), "llm");
    assert_eq!(recipe_workload("name = \"m\"\n", None).unwrap(), "llm");
    // Any valid lowercase task passes, no allowlist.
    for task in ["detect", "decide", "rerank", "ocr_v2"] {
        let recipe = format!("[serve]\ntask = \"{task}\"\n");
        assert_eq!(recipe_workload(&recipe, None).unwrap(), task, "{task}");
    }
    let err = recipe_workload(toml, Some("nope")).unwrap_err().to_string();
    assert!(err.contains("big") && err.contains("small"), "{err}");
    assert!(recipe_workload("name = \"m\"\n", Some("x")).is_err());
    assert!(recipe_workload("[serve]\ntask = \"Bad Task\"\n", None).is_err());
    assert!(recipe_workload("[serve]\ntask = \"\"\n", None).is_err());
}

#[test]
fn live_workload_mapping() {
    let live = "default_profile = \"talk\"\n[serve]\ntask = \"embed\"\n\n[profile.talk.serve]\ntask = \"live\"\n\n[profile.plain]\nunset = [\"task\"]\n";
    assert_eq!(recipe_workload(live, None).unwrap(), "live");
    assert_eq!(recipe_workload(live, Some("talk")).unwrap(), "live");
    assert_eq!(recipe_workload(live, Some("plain")).unwrap(), "llm");
    let base = "[serve]\ntask = \"live\"\n";
    assert_eq!(recipe_workload(base, None).unwrap(), "live");
}

#[test]
fn realtime_needs_live() {
    let mut cfg = LocalConfig::default();
    assert!(!cfg.to_desired_state(64 * GIB, true).settings.realtime);
    cfg.instances.push(instance("aaaa1111bbbb", "chat", "llm"));
    cfg.instances
        .push(instance("cccc2222dddd", "stt", "transcribe"));
    assert!(!cfg.to_desired_state(64 * GIB, true).settings.realtime);
    cfg.instances.push(instance("eeee3333ffff", "talk", "live"));
    assert!(cfg.to_desired_state(64 * GIB, true).settings.realtime);
    cfg.remove_matching("talk").unwrap();
    assert!(!cfg.to_desired_state(64 * GIB, true).settings.realtime);
}

#[test]
fn p2p_settings_roundtrip() {
    // Legacy local.toml without p2p fields: p2p on, seed off.
    let legacy: LocalConfig =
        toml::from_str("version = 1\n[settings]\nbind = \"127.0.0.1\"\nport = 8080\n").unwrap();
    let canonical =
        "version = 1\ninstances = []\n\n[settings]\nbind = \"127.0.0.1\"\nport = 8080\n";
    assert_eq!(toml::to_string_pretty(&legacy).unwrap(), canonical);
    let decoded: LocalConfig = toml::from_str(canonical).unwrap();
    assert_eq!(toml::to_string_pretty(&decoded).unwrap(), canonical);
    assert_eq!(legacy.settings.p2p.p2p, None);
    assert_eq!(legacy.settings.p2p.p2p_seed, None);
    assert!(legacy.settings.p2p.p2p_enabled());
    assert!(!legacy.settings.p2p.p2p_seed_enabled());

    let desired_legacy = legacy.to_desired_state(64 * GIB, true);
    assert!(desired_legacy.settings.p2p.p2p_enabled());
    assert!(!desired_legacy.settings.p2p.p2p_seed_enabled());

    // Explicit opt-out and opt-in seeding persist and flow to DesiredSettings.
    let mut cfg = LocalConfig::default();
    cfg.settings.p2p.p2p = Some(false);
    cfg.settings.p2p.p2p_seed = Some(true);
    let serialized = toml::to_string_pretty(&cfg).unwrap();
    let reparsed: LocalConfig = toml::from_str(&serialized).unwrap();
    assert_eq!(
        serialized,
        format!("{canonical}p2p = false\np2p_seed = true\n")
    );
    assert_eq!(toml::to_string_pretty(&reparsed).unwrap(), serialized);
    assert_eq!(reparsed.settings.p2p.p2p, Some(false));
    assert_eq!(reparsed.settings.p2p.p2p_seed, Some(true));
    assert!(!reparsed.settings.p2p.p2p_enabled());
    assert!(reparsed.settings.p2p.p2p_seed_enabled());

    let desired = reparsed.to_desired_state(64 * GIB, true);
    assert_eq!(desired.settings.p2p.p2p, Some(false));
    assert_eq!(desired.settings.p2p.p2p_seed, Some(true));
}

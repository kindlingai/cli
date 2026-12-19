use super::*;
use crate::paths::InstallMode;
use crate::proto::GIB;
use crate::recipe::validate_recipe;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_paths(label: &str) -> (PathBuf, Paths) {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-local-state-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

fn sample_recipe(name: &str) -> String {
    format!(
        "name = \"{name}\"\n\n[weights]\nhf = \"kindlingai/{name}@0123456789abcdef0123456789abcdef01234567\"\n\n[serve]\ntask = \"generate\"\nserved_model_name = \"{name}\"\n"
    )
}

#[test]
fn toml_round_trips() {
    let (dir, paths) = temp_paths("roundtrip");
    assert!(load_local_config(&paths).unwrap().is_none());
    assert!(!is_linked(&paths));

    let mut cfg = LocalConfig::default();
    cfg.settings.bind = "0.0.0.0".to_string();
    cfg.settings.port = 9090;
    cfg.settings.headroom_bytes = Some(4 * GIB);

    let inst1 = cfg.upsert_instance(LocalInstance {
        id: "aaaa1111bbbb".to_string(),
        model_name: "alpha".to_string(),
        recipe_source: Some("alpha-1x-spark".to_string()),
        recipe_toml: sample_recipe("alpha"),
        workload: "llm".to_string(),
        profile: None,
        budget_bytes: 0,
        disk_bytes: 1024,
        gated: false,
        start_seq: 1,
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(4),
            served_model_name: None,
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
    });
    assert_eq!(inst1.id, "aaaa1111bbbb");

    let inst2 = cfg.upsert_instance(LocalInstance {
        id: "cccc2222dddd".to_string(),
        model_name: "beta".to_string(),
        recipe_source: Some("beta-1x-spark".to_string()),
        recipe_toml: sample_recipe("beta"),
        workload: "llm".to_string(),
        profile: None,
        budget_bytes: 20 * GIB,
        disk_bytes: 2048,
        gated: true,
        start_seq: 1,
        knobs: InstanceKnobs::default(),
    });
    assert_eq!(inst2.id, "cccc2222dddd");

    save_local_config(&paths, &cfg).unwrap();
    let reloaded = load_local_config(&paths).unwrap().unwrap();
    assert_eq!(reloaded, cfg);

    let desired = reloaded.to_desired_state(64 * GIB, true);
    assert_eq!(desired.settings.bind, "0.0.0.0");
    assert_eq!(desired.settings.port, 9090);
    assert_eq!(desired.settings.headroom_bytes, 4 * GIB);
    assert!(!desired.settings.auto_update);
    assert_eq!(desired.instances.len(), 2);

    // inst1 auto budget is 40 GiB (64-4-20).
    assert_eq!(desired.instances[0].instance_id, "aaaa1111bbbb");
    assert_eq!(desired.instances[0].budget_bytes, 40 * GIB);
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
        id: generate_instance_id(),
        model_name: "ALPHA".to_string(),
        recipe_source: Some("alpha-1x-spark".to_string()),
        recipe_toml: sample_recipe("alpha"),
        workload: "llm".to_string(),
        profile: None,
        budget_bytes: 0,
        disk_bytes: 1024,
        gated: false,
        start_seq: 1,
        knobs: InstanceKnobs::default(),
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
    let (name, toml_str) = synthesize_pinned_hf_recipe(spec, None).unwrap();
    assert_eq!(name, "demo-model");
    let validated = validate_recipe(&toml_str).unwrap();
    assert_eq!(validated.repos, vec!["kindlingai/demo-model".to_string()]);
    assert_eq!(validated.served_model_name.as_deref(), Some("demo-model"));
}

#[test]
fn workload_follows_task() {
    let toml = "[serve]\ntask = \"embed\"\n\n[profile.big.serve]\ntask = \"generate\"\n\n[profile.small]\nabout = \"x\"\n";
    assert_eq!(recipe_workload(toml, None).unwrap(), "embed");
    assert_eq!(recipe_workload(toml, Some("small")).unwrap(), "embed");
    assert_eq!(recipe_workload(toml, Some("big")).unwrap(), "llm");
    assert_eq!(recipe_workload("name = \"m\"\n", None).unwrap(), "llm");
    assert_eq!(
        recipe_workload("[serve]\ntask = \"detect\"\n", None).unwrap(),
        "detect"
    );
    assert_eq!(
        recipe_workload("[serve]\ntask = \"decide\"\n", None).unwrap(),
        "decide"
    );
    // Any valid lowercase task passes, no allowlist.
    assert_eq!(
        recipe_workload("[serve]\ntask = \"rerank\"\n", None).unwrap(),
        "rerank"
    );
    assert_eq!(
        recipe_workload("[serve]\ntask = \"ocr_v2\"\n", None).unwrap(),
        "ocr_v2"
    );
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
    let instance = |id: &str, name: &str, workload: &str| LocalInstance {
        id: id.to_string(),
        model_name: name.to_string(),
        recipe_source: None,
        recipe_toml: sample_recipe(name),
        workload: workload.to_string(),
        profile: None,
        budget_bytes: 0,
        disk_bytes: 0,
        gated: false,
        start_seq: 1,
        knobs: InstanceKnobs::default(),
    };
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
    assert_eq!(legacy.settings.p2p, None);
    assert_eq!(legacy.settings.p2p_seed, None);
    assert!(legacy.settings.p2p_enabled());
    assert!(!legacy.settings.p2p_seed_enabled());

    let desired_legacy = legacy.to_desired_state(64 * GIB, true);
    assert!(desired_legacy.settings.p2p_enabled());
    assert!(!desired_legacy.settings.p2p_seed_enabled());

    // Explicit opt-out and opt-in seeding persist and flow to DesiredSettings.
    let mut cfg = LocalConfig::default();
    cfg.settings.p2p = Some(false);
    cfg.settings.p2p_seed = Some(true);
    let serialized = toml::to_string_pretty(&cfg).unwrap();
    let reparsed: LocalConfig = toml::from_str(&serialized).unwrap();
    assert_eq!(reparsed.settings.p2p, Some(false));
    assert_eq!(reparsed.settings.p2p_seed, Some(true));
    assert!(!reparsed.settings.p2p_enabled());
    assert!(reparsed.settings.p2p_seed_enabled());

    let desired = reparsed.to_desired_state(64 * GIB, true);
    assert_eq!(desired.settings.p2p, Some(false));
    assert_eq!(desired.settings.p2p_seed, Some(true));
}

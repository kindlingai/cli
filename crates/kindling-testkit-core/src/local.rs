use kindling_core::{
    local_state::*,
    paths::{InstallMode, Paths},
    proto::{GIB, InstanceKnobs},
};
use std::path::PathBuf;
pub fn temp_paths(label: &str) -> (PathBuf, Paths) {
    let dir = kindling_testkit::temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

fn sample_recipe(name: &str) -> String {
    format!(
        "name = \"{name}\"\n\n[weights]\nhf = \"kindlingai/{name}@0123456789abcdef0123456789abcdef01234567\"\n\n[serve]\ntask = \"generate\"\nserved_model_name = \"{name}\"\n"
    )
}

pub fn instance(id: &str, name: &str, workload: &str) -> LocalInstance {
    LocalInstance {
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
    }
}

pub fn config_pair() -> (LocalConfig, LocalInstance, LocalInstance) {
    let mut cfg = LocalConfig::default();
    cfg.settings.bind = "0.0.0.0".to_string();
    cfg.settings.port = 9090;
    cfg.settings.headroom_bytes = Some(4 * GIB);
    let alpha = LocalInstance {
        recipe_source: Some("alpha-1x-spark".into()),
        disk_bytes: 1024,
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(4),
            ..Default::default()
        },
        ..instance("aaaa1111bbbb", "alpha", "llm")
    };
    let beta = LocalInstance {
        recipe_source: Some("beta-1x-spark".into()),
        budget_bytes: 20 * GIB,
        disk_bytes: 2048,
        gated: true,
        ..instance("cccc2222dddd", "beta", "llm")
    };

    (cfg, alpha, beta)
}

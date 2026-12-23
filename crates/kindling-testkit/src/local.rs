use crate::commands::sample_recipe;
pub use crate::commands::temp_paths;
use kindling_core::proto::{GIB, InstanceKnobs};
use kindling_local::local_state::*;

pub fn instance(id: &str, name: &str, workload: &str) -> LocalInstance {
    LocalInstance {
        id: id.to_string(),
        model_name: name.to_string(),
        recipe_source: None,
        recipe_toml: sample_recipe(name),
        recipe_json: None,
        workload: workload.to_string(),
        profile: None,
        budget_bytes: 0,
        memory_limit_bytes: None,
        disk_bytes: 0,
        gated: false,
        min_tesserax: None,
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

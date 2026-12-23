use super::*;
use kindling_core::proto::{DesiredInstance, InstanceReason};
use kindling_core::recipe::model_json;
use serde_json::json;
use std::path::Path;
use std::time::Duration;

const HF: &str = "kindlingai/jsonm@0123456789abcdef0123456789abcdef01234567";

fn toml_recipe(name: &str) -> String {
    format!(
        "name = \"{name}\"\n[weights]\nhf = \"{HF}\"\n[serve]\ntask = \"generate\"\n\
         served_model_name = \"{name}\"\n[profile.fast.serve]\nslots = 2\n"
    )
}

fn json_recipe(name: &str) -> String {
    let flat = json!({
        "name": name,
        "weights": { "hf": HF },
        "serve": { "task": "generate", "served_model_name": name },
    });
    model_json(&flat, "llm", "default").unwrap()
}

/// Other JSON bytes of the recipe, maybe with `slots`.
fn edited(json: &str, slots: Option<u64>) -> String {
    let mut doc: serde_json::Value = serde_json::from_str(json).unwrap();
    doc["model"]["title"] = "Another title".into();
    if let Some(n) = slots {
        doc["variants"][0]["serve"]["slots"] = n.into();
    }
    serde_json::to_string(&doc).unwrap()
}

fn instance(id: &str, toml: Option<String>, json: Option<String>) -> DesiredInstance {
    DesiredInstance {
        recipe_toml: toml.unwrap_or_default(),
        recipe_json: json,
        profile: Some("fast".to_string()),
        ..make_instance(id, "jsonm", 1, 2 * GIB, GIB, false)
    }
}

/// Starts `inst` on a fake engine of `version`.
async fn start(
    version: &str,
    inst: DesiredInstance,
) -> (
    Arc<kindling_runtime::supervisor::Supervisor>,
    kindling_local::paths::Paths,
    std::path::PathBuf,
) {
    let (dir, paths) = test_paths("recipe-json");
    let log = dir.join("argv.log");
    let wrapper = fake_tesserax_wrapper(&dir, &[("FAKE_DUMP_ENV", log.to_str().unwrap())]);
    let sup = test_supervisor(&paths, wrapper, version, 20 * GIB, 500 * GIB);
    sup.apply_desired(desired_state(8 * GIB, vec![inst])).await;
    (sup, paths, dir)
}

fn files(paths: &kindling_local::paths::Paths, id: &str) -> (bool, bool) {
    let dir = paths.instance_dir(id);
    (
        dir.join("model.json").exists(),
        dir.join("recipe.toml").exists(),
    )
}

fn argv(dir: &Path) -> String {
    fs::read_to_string(dir.join("argv.log")).unwrap_or_default()
}

#[tokio::test]
async fn json_on_new_engine() {
    let id = "jsnn11110001";
    let inst = instance(id, Some(toml_recipe("jsonm")), Some(json_recipe("jsonm")));
    let (sup, paths, dir) = start("0.8.20", inst).await;
    wait_for_port_file(&paths, id).await;
    assert_eq!(files(&paths, id), (true, false));
    let args = argv(&dir);
    assert!(args.contains(" serve "), "{args}");
    assert!(!args.contains("--profile"), "{args}");
    cleanup(&sup, &dir).await;
}

#[tokio::test]
async fn toml_on_old_engine() {
    let id = "jsnn11110002";
    let inst = instance(id, Some(toml_recipe("jsonm")), Some(json_recipe("jsonm")));
    let (sup, paths, dir) = start("0.8.19", inst).await;
    wait_for_port_file(&paths, id).await;
    assert_eq!(files(&paths, id), (false, true));
    assert!(argv(&dir).contains("--profile fast"), "{}", argv(&dir));
    cleanup(&sup, &dir).await;
}

#[tokio::test]
async fn json_only_refused() {
    let id = "jsnn11110003";
    let (sup, paths, dir) = start("0.8.19", instance(id, None, Some(json_recipe("jsonm")))).await;
    let status = &sup.statuses().await[0];
    assert_eq!(status.state, InstanceState::Failed);
    assert_eq!(status.reason, Some(InstanceReason::UnsupportedTesserax));
    assert_eq!(files(&paths, id), (false, false));
    let log = fs::read_to_string(paths.instance_log_file(id)).unwrap();
    assert!(log.contains("0.8.20") && log.contains("0.8.19"), "{log}");
    cleanup(&sup, &dir).await;
}

#[tokio::test]
async fn format_change_keeps_running() {
    let id = "jsnn11110004";
    let (sup, paths, dir) = start("0.8.20", instance(id, Some(toml_recipe("jsonm")), None)).await;
    wait_for_port_file(&paths, id).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while sup.statuses().await[0].state != InstanceState::Running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the instance runs");
    assert_eq!(files(&paths, id), (false, true));
    let port = fs::read_to_string(paths.instance_port_file(id)).unwrap();

    // TOML only, then both, then JSON only without a profile.
    let json = json_recipe("jsonm");
    let mut json_only = instance(id, None, Some(json.clone()));
    json_only.profile = None;
    for next in [
        instance(id, Some(toml_recipe("jsonm")), Some(json)),
        json_only,
    ] {
        sup.apply_desired(desired_state(8 * GIB, vec![next])).await;
        assert_eq!(sup.statuses().await[0].state, InstanceState::Running);
    }
    assert_eq!(
        fs::read_to_string(paths.instance_port_file(id)).unwrap(),
        port
    );
    assert_eq!(argv(&dir).matches(" serve ").count(), 1);

    // Other JSON bytes, with or without the TOML.
    let reformatted = edited(&json_recipe("jsonm"), None);
    let mut same = instance(id, None, Some(reformatted.clone()));
    same.profile = None;
    let with_toml = instance(id, Some(toml_recipe("jsonm")), Some(reformatted));
    for next in [same, with_toml] {
        sup.apply_desired(desired_state(8 * GIB, vec![next])).await;
        assert_eq!(sup.statuses().await[0].state, InstanceState::Running);
    }
    assert_eq!(argv(&dir).matches(" serve ").count(), 1);

    // Changed `slots` in the JSON alone restart it.
    let mut changed = instance(id, None, Some(edited(&json_recipe("jsonm"), Some(3))));
    changed.profile = None;
    sup.apply_desired(desired_state(8 * GIB, vec![changed]))
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while argv(&dir).matches(" serve ").count() < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a changed JSON recipe restarts");
    assert_eq!(files(&paths, id), (true, false));
    cleanup(&sup, &dir).await;
}

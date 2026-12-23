use super::*;
use kindling_local::paths::{InstallMode, Paths};
use kindling_runtime::guard::GIB;
use kindling_runtime::tune::TuneManager;
use kindling_testkit::guard::{fake_tesserax_wrapper, test_supervisor};
use kindling_testkit::tune::{TEST_TOKEN, wait_for};
use std::time::Duration;

#[tokio::test]
async fn json_job_overlay() {
    let state_dir = temp_state_dir("json-job");
    let tune_log = state_dir.join("tune-args.log");
    let flat = serde_json::json!({
        "name": "json-tune",
        "weights": { "hf": "kindlingai/json-tune@0123456789abcdef0123456789abcdef01234567" },
        "serve": { "task": "generate", "served_model_name": "json-tune" },
    });
    let mut job: DesiredTuneJob = sample_tune_job("tr_json_01", "json-tune", false);
    job.recipe_toml = String::new();
    job.recipe_json = Some(kindling_core::recipe::model_json(&flat, "llm", "default").unwrap());
    let portal = tune_portal(pick_free_port(), job.clone()).await;

    // The daemon binary's engine is too old for JSON.
    fs::write(state_dir.join("token"), format!("{TEST_TOKEN}\n")).unwrap();
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let wrapper =
        fake_tesserax_wrapper(&state_dir, &[("FAKE_TUNE_LOG", tune_log.to_str().unwrap())]);
    let sup = test_supervisor(&paths, wrapper, "0.8.20", 128 * GIB, 500 * GIB);
    let tune = TuneManager::new(sup, reqwest::Client::new(), portal.url.clone());
    tune.apply_desired(Some(job)).await;
    let done = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(done, "expected /finish");

    let fin = &portal.finish_payloads().await[0];
    assert_eq!(fin["status"], "completed");
    assert!(fin.get("overlay_toml").is_none());
    let overlay: Value = serde_json::from_str(fin["overlay_json"].as_str().unwrap()).unwrap();
    assert_eq!(overlay["lower"]["shape"][0][0], "gemm_q4:bm");
    assert!(state_dir.join("tune/tr_json_01/model.json").is_file());
    assert!(!state_dir.join("tune/tr_json_01/recipe.toml").exists());
    let args = fs::read_to_string(&tune_log).unwrap();
    assert!(
        args.contains("overlay.json") && !args.contains("--profile"),
        "{args}"
    );
    let _ = fs::remove_dir_all(&state_dir);
}

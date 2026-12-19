pub(crate) use kindling_testkit::bench::*;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
pub fn bench_recipe(root: &Path) -> (Value, String) {
    let (mut command, recipe_toml) = recipe_command(root, "bench-demo");
    let out_path = root.join("result.json");
    let telemetry_out = root.join("artifacts/telemetry.json");
    let card_out = root.join("artifacts/card.txt");
    let output = command
        .args([
            "--tasks",
            "2",
            "--warmup-tasks",
            "1",
            "--history-words",
            "0",
            "--slots",
            "4",
            "--json",
            "--out",
            out_path.to_str().unwrap(),
            "--telemetry-out",
            telemetry_out.to_str().unwrap(),
            "--card-out",
            card_out.to_str().unwrap(),
        ])
        .output()
        .expect("run kindling bench recipe mode");

    assert!(
        output.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    // Stdout must be one strict kindling-bench-v1 JSON object.
    let parsed: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout was not strict JSON: {e}\nstdout:\n{}",
            String::from_utf8_lossy(&output.stdout)
        )
    });
    (parsed, recipe_toml)
}

pub fn check_environment(parsed: &Value) {
    // Environment fields.
    assert_eq!(
        parsed["environment"]["kindling_version"],
        kindling::DAEMON_VERSION
    );
    assert!(parsed["environment"]["tesserax_version"].is_string());
    assert_eq!(parsed["environment"]["realmark_version"], "ripal-v19");
    assert_eq!(parsed["environment"]["machine"]["backend"], "cuda");
    assert_eq!(parsed["environment"]["machine"]["device"], "Fake GPU 128GB");
}

pub fn check_target(parsed: &Value, recipe_toml: &str) {
    // Target fields.
    assert_eq!(parsed["target"]["mode"], "recipe");
    assert_eq!(
        parsed["target"]["recipe_sha256"],
        sha256_hex(recipe_toml.as_bytes())
    );
    assert_eq!(parsed["target"]["model"], "bench-demo");
    assert_eq!(parsed["target"]["knobs"]["slots"], 4);
    let base_url = parsed["target"]["base_url"].as_str().unwrap();
    assert!(
        base_url.starts_with("http://127.0.0.1:") && base_url.ends_with("/v1"),
        "unexpected base_url: {base_url}"
    );
}

pub fn check_summary(parsed: &Value) {
    // Embedded Realmark summary & JSON mode flags.
    assert_eq!(parsed["realmark"]["schema"], "ripal-summary-v1");
    assert_eq!(parsed["realmark"]["status"], "ok");
    assert_eq!(parsed["realmark"]["observed_model"], "bench-demo");
    assert_eq!(
        parsed["realmark"]["requested_lanes"],
        serde_json::json!([1, 2])
    );
    assert_eq!(parsed["realmark"]["echo_argv"]["ui"], "plain");
    assert_eq!(parsed["realmark"]["echo_argv"]["color"], "never");
    assert_eq!(parsed["realmark"]["echo_argv"]["quiet"], true);
}

pub fn check_artifacts(root: &Path, parsed: &Value) {
    let out_path = root.join("result.json");
    let telemetry_out = root.join("artifacts/telemetry.json");
    let card_out = root.join("artifacts/card.txt");
    // Artifacts persisted and match `--out`.
    assert!(out_path.is_file());
    let file_json: Value =
        serde_json::from_str(&fs::read_to_string(&out_path).unwrap()).expect("valid --out JSON");
    assert_eq!(&file_json, parsed);

    assert!(telemetry_out.is_file());
    assert!(card_out.is_file());
    assert!(
        fs::read_to_string(&card_out)
            .unwrap()
            .contains("REALMARK CARD for bench-demo")
    );
    assert_eq!(
        parsed["artifacts"]["telemetry_path"],
        telemetry_out.to_str().unwrap()
    );
    assert_eq!(parsed["artifacts"]["card_path"], card_out.to_str().unwrap());
}

pub fn check_termination(root: &Path) {
    let pid_file = root.join("tesserax.pid");
    // fake_tesserax must have run and been cleanly terminated.
    let pid: i32 = fs::read_to_string(&pid_file)
        .expect("server pid recorded")
        .trim()
        .parse()
        .expect("parse pid");
    for _ in 0..60 {
        if !is_pid_alive(pid) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !is_pid_alive(pid),
        "fake_tesserax (pid {pid}) must be terminated after kindling bench exits"
    );
}

pub fn endpoint_report(output: std::process::Output) -> Value {
    assert!(
        output.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let parsed: Value = serde_json::from_slice(&output.stdout).expect("valid JSON stdout");
    parsed
}

pub fn check_probe(parsed: &Value) {
    assert!(parsed["environment"]["tesserax_version"].is_null());
    assert_eq!(parsed["realmark"]["mode"], "probe_only");
    assert_eq!(parsed["realmark"]["observed_model"], "remote-model");
    assert_eq!(
        parsed["realmark"]["echo_argv"]["api_key_env"],
        "CUSTOM_TOKEN_ENV"
    );
    assert_eq!(
        parsed["realmark"]["echo_argv"]["unknown"],
        serde_json::json!(["--seed", "123"])
    );
    assert!(parsed["artifacts"]["telemetry_path"].is_null());
    assert!(parsed["artifacts"]["card_path"].is_null());
}

pub fn bench_partial(root: &Path) -> (Value, PathBuf) {
    let (mut command, _) = recipe_command(root, "partial-demo");
    let out_path = root.join("partial.json");
    let output = command
        .env("MOCK_STATUS", "partial")
        .env("MOCK_EXIT_CODE", "2")
        .env("MOCK_TERM_REASON", "server returned 429 overload")
        .args(["--json", "--out", out_path.to_str().unwrap()])
        .output()
        .expect("run kindling bench with partial failure");

    assert_eq!(
        output.status.code(),
        Some(2),
        "expected exit code 2, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let parsed: Value =
        serde_json::from_slice(&output.stdout).expect("strict JSON on non-zero exit");
    (parsed, out_path)
}

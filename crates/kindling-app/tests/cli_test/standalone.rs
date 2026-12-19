use kindling::control::is_socket_reachable;
use kindling_testkit::kindling_bin;
pub(crate) use kindling_testkit::standalone::*;

use reqwest::Client;
use serde_json::{Value, json};
use std::fs;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
fn v2_ids(out: &std::process::Output) -> Vec<String> {
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    rows.iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

pub async fn start_standalone(state_dir: &Path, proxy_port: u16) -> (ChildGuard, PathBuf) {
    let (daemon, sock) = spawn_local(state_dir, proxy_port, false).await;
    assert!(
        is_socket_reachable(&sock).await,
        "control.sock did not become reachable"
    );
    let sock_mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600, "user-mode control.sock must be 0600");
    (daemon, sock)
}

pub fn daemon_status(state_dir: &Path) {
    // `kindling system daemon status --json`
    let ds = run_cli(
        state_dir,
        &["system", "daemon", "status", "--json", "--state-dir"],
    );
    assert!(ds.status.success());
    let ds_json: Value = serde_json::from_slice(&ds.stdout).unwrap();
    assert_eq!(ds_json["running"], true);
    assert_eq!(ds_json["status"]["mode"], "standalone");
    assert_eq!(ds_json["status"]["linked"], false);
}

pub fn serve_alpha(base: &Path, state_dir: &Path, proxy_port: u16) -> PathBuf {
    // Serve a local recipe detached via `kindling serve -d`.
    let recipe_file = base.join("standalone-alpha.toml");
    fs::write(&recipe_file, sample_recipe("standalone-alpha")).unwrap();

    let serve_out = Command::new(kindling_bin())
        .args(["serve"])
        .arg(&recipe_file)
        .args(["-d", "--port"])
        .arg(proxy_port.to_string())
        .arg("--state-dir")
        .arg(state_dir)
        .output()
        .unwrap();
    crate::assert_success(&serve_out, "serve -d");
    recipe_file
}

pub async fn wait_alpha(proxy_port: u16) {
    // Wait for OpenAI proxy `/v1/models` to list `standalone-alpha`.
    let http = Client::builder().no_proxy().build().unwrap();
    let models_url = format!("http://127.0.0.1:{proxy_port}/v1/models");
    let mut saw_model = false;
    let _ = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(resp) = http.get(&models_url).send().await
                && resp.status().is_success()
                && let Ok(val) = resp.json::<Value>().await
                && val["data"]
                    .as_array()
                    .is_some_and(|arr| arr.iter().any(|m| m["id"] == "standalone-alpha"))
            {
                saw_model = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        saw_model,
        "standalone-alpha never appeared on OpenAI proxy /v1/models"
    );
}

pub fn check_alpha(state_dir: &Path, command: &str) {
    let out = run_cli(state_dir, &[command, "--json", "--state-dir"]);
    assert!(out.status.success(), "{command}");
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["running"], true, "{command}");
    assert_eq!(status["mode"], "standalone", "{command}");
    assert_eq!(
        status["instances"][0]["model_name"], "standalone-alpha",
        "{command}"
    );
    assert_eq!(status["instances"][0]["state"], "running", "{command}");
}

pub fn stop_alpha(state_dir: &Path) {
    // `kindling logs standalone-alpha` resolves by model name in standalone mode.
    let logs_out = run_cli(
        state_dir,
        &["logs", "standalone-alpha", "-n", "10", "--state-dir"],
    );
    crate::assert_success(&logs_out, "logs standalone-alpha");

    // `kindling stop standalone-alpha` removes it via control.sock.
    let stop_out = run_cli(state_dir, &["stop", "standalone-alpha", "--state-dir"]);
    crate::assert_success(&stop_out, "stop");

    let ps_after = run_cli(state_dir, &["ps", "--json", "--state-dir"]);
    let ps_after_json: Value = serde_json::from_slice(&ps_after.stdout).unwrap();
    assert_eq!(ps_after_json["instances"].as_array().unwrap().len(), 0);
}

pub fn reject_linked(state_dir: &Path, recipe_file: &Path) {
    // With <state>/token (linked), `serve -d` must refuse cleanly.
    fs::write(state_dir.join("token"), "kdm_linked_test\n").unwrap();
    let linked_serve = Command::new(kindling_bin())
        .args(["serve"])
        .arg(recipe_file)
        .args(["-d", "--state-dir"])
        .arg(state_dir)
        .output()
        .unwrap();
    assert!(!linked_serve.status.success());
    let stderr = String::from_utf8_lossy(&linked_serve.stderr);
    assert!(
        stderr.contains("Portal"),
        "expected Portal guidance on linked serve -d, got: {stderr}"
    );
}

pub fn daemon_token(state_dir: &Path) {
    // `hf-token` works via control.sock when linked, silent when piped.
    let hf_set_out = pipe_hf(state_dir, b"hf_daemon_routed_token_555\n", Stdio::piped());
    crate::assert_success(&hf_set_out, "hf-token set via daemon");
    assert!(
        hf_set_out.stderr.is_empty(),
        "piped hf-token set should not emit an interactive prompt: {}",
        String::from_utf8_lossy(&hf_set_out.stderr)
    );
    assert_eq!(
        fs::read(state_dir.join("hf_token")).unwrap(),
        b"hf_daemon_routed_token_555\n"
    );

    let hf_status = run_cli(
        state_dir,
        &["models", "hf-token", "status", "--json", "--state-dir"],
    );
    assert!(hf_status.status.success());
    let hf_status_json: Value = serde_json::from_slice(&hf_status.stdout).unwrap();
    assert_eq!(hf_status_json["configured"], true);
    assert!(!String::from_utf8_lossy(&hf_status.stdout).contains("555"));

    let hf_clear = run_cli(state_dir, &["models", "hf-token", "clear", "--state-dir"]);
    assert!(hf_clear.status.success());
    assert!(!state_dir.join("hf_token").exists());
}

pub fn stop_daemon(state_dir: &Path, daemon: &mut ChildGuard, sock: &Path) {
    // `kindling system daemon stop` shuts down the daemon cleanly.
    let daemon_stop = run_cli(state_dir, &["system", "daemon", "stop", "--state-dir"]);
    assert!(daemon_stop.status.success());
    let status = daemon.0.wait().unwrap();
    assert!(status.success(), "daemon should exit cleanly on stop");
    assert!(!sock.exists(), "control.sock should be removed on shutdown");
}

pub fn stopped_status(state_dir: &Path) {
    // `status --json` works with the daemon stopped.
    let stopped_status = run_cli(state_dir, &["status", "--json", "--state-dir"]);
    assert!(stopped_status.status.success());
    let stopped_json: Value = serde_json::from_slice(&stopped_status.stdout).unwrap();
    assert_eq!(stopped_json["running"], false);
    assert_eq!(stopped_json["mode"], "portal");
    assert_eq!(stopped_json["linked"], true);
    assert_eq!(stopped_json["instances"].as_array().unwrap().len(), 0);
}

pub async fn start_legacy(state_dir: &Path, proxy_port: u16) -> ChildGuard {
    let (daemon, sock) = spawn_local(state_dir, proxy_port, true).await;
    assert!(is_socket_reachable(&sock).await);
    daemon
}

pub fn serve_profile(state_dir: &Path, recipe_file: &Path, log: &Path) {
    let out = profile_command(state_dir, recipe_file, log)
        .output()
        .unwrap();
    crate::assert_success(&out, "serve -d");
}

pub fn stored_profile(state_dir: &Path) {
    let local = fs::read_to_string(state_dir.join("local.toml")).unwrap();
    assert!(local.contains("profile = \"fast\""), "{local}");
    assert!(
        local.contains("default_reasoning_effort = \"high\""),
        "{local}"
    );
    assert!(local.contains("workload = \"embed\""), "{local}");
    assert!(
        local.contains(&format!("budget_bytes = {}", 8u64 << 30)),
        "{local}"
    );
}

pub fn profile_verbs(log: &Path) {
    for flag in [
        "--profile fast size",
        "--profile fast fetch",
        "--profile fast serve",
        "--default-reasoning-effort high",
    ] {
        assert!(
            wait_for_log_line(log, flag),
            "missing {flag}: {:?}",
            fs::read_to_string(log)
        );
    }
}

pub fn check_live(out: std::process::Output, state_dir: &Path, log: &Path) {
    crate::assert_success(&out, "serve -d");
    let local = fs::read_to_string(state_dir.join("local.toml")).unwrap();
    assert!(local.contains("workload = \"live\""), "{local}");
    assert!(
        wait_for_log_line(log, " serve"),
        "tesserax serve never started: {:?}",
        fs::read_to_string(log)
    );
}

pub fn check_preflight(log: &Path) {
    let argv = fs::read_to_string(log).unwrap();
    assert!(
        argv.lines().any(|l| l.contains("--profile fast size")),
        "{argv}"
    );
    assert!(
        !argv
            .lines()
            .any(|l| l.contains(" serve") || l.contains(" fetch")),
        "tesserax serve/fetch started despite a failed preflight:\n{argv}"
    );
}

pub fn list_legacy(state_dir: &Path, mock_url: &str, tesserax: &Path) {
    // `kindling recipes list --backend cuda --hardware geforce --json`
    let filters = ["--backend", "cuda", "--hardware", "geforce"];
    let list_out = recipe_list(state_dir, mock_url, tesserax, "0.8.3", &filters);
    crate::assert_success(&list_out, "recipes list");
    // The default fake engine is too old for v2.
    let listed: Value = serde_json::from_slice(&list_out.stdout).unwrap();
    let arr = listed.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "demo-rtx-5090");
}

pub fn check_index(state_dir: &Path, mock_url: &str, tesserax: &Path) {
    // index.v2.json is fetched and cached like index.json.
    let list_v2 = recipe_list(state_dir, mock_url, tesserax, "0.8.5", &[]);
    let ids = v2_ids(&list_v2);
    // The engine cannot read this repo, so no v2 row.
    assert_eq!(ids, ["demo-rtx-5090", "demo-mac-m4"]);
    let cache = fs::read_dir(state_dir.join("cache/recipes")).unwrap();
    let names: Vec<String> = cache
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into())
        .collect();
    assert!(
        names.iter().any(|n| n.ends_with("-index.v2.json")),
        "{names:?}"
    );

    // Cache file should be populated under <state>/cache/recipes/
    assert!(
        fs::read_dir(state_dir.join("cache/recipes"))
            .unwrap()
            .next()
            .is_some()
    );
}

pub fn show_recipe(state_dir: &Path, mock_url: &str) {
    // `kindling recipes show demo-rtx-5090 --json`
    let args = [
        "recipes",
        "show",
        "demo-rtx-5090",
        "--repo",
        mock_url,
        "--json",
        "--state-dir",
    ];
    let show_out = run_cli(state_dir, &args);
    assert!(show_out.status.success());
    let shown: Value = serde_json::from_slice(&show_out.stdout).unwrap();
    assert_eq!(shown["entry"]["id"], "demo-rtx-5090");
    assert!(
        shown["recipe_toml"]
            .as_str()
            .unwrap()
            .contains("kindlingai/demo-model@")
    );
}

pub fn size_recipe(state_dir: &Path, out_dir: &Path, tesserax: &Path) {
    // `kindling recipes check <out_dir>`
    let check_out = Command::new(kindling_bin())
        .args(["recipes", "check"])
        .arg(out_dir)
        .output()
        .unwrap();
    assert!(check_out.status.success());
    assert!(String::from_utf8_lossy(&check_out.stdout).contains("ok (1 repo)"));

    // `kindling recipes size <out_dir> --json --tesserax <fake>`
    let size_out = Command::new(kindling_bin())
        .args(["recipes", "size"])
        .arg(out_dir)
        .args(["--json", "--state-dir"])
        .arg(state_dir)
        .arg("--tesserax")
        .arg(tesserax)
        .output()
        .unwrap();
    crate::assert_success(&size_out, "recipes size");
    let size_json: Value = serde_json::from_slice(&size_out.stdout).unwrap();
    assert_eq!(size_json["fits"], true);
    assert_eq!(size_json["device_backend"], "cuda");
}

pub fn check_pinned(base: &Path, mock_url: &str, tesserax: &Path) {
    // A pinned Hugging Face ref never fetches index.v2.json.
    let pinned_state = base.join("pinned-state");
    let pinned = "kindlingai/demo-model@0123456789abcdef0123456789abcdef01234567";
    let run_out = Command::new(kindling_bin())
        .args(["run", pinned, "hi", "--repo", mock_url, "--state-dir"])
        .arg(&pinned_state)
        .env("KINDLING_TESSERAX_BIN", tesserax)
        .env("FAKE_VERSION", "0.8.5")
        .output()
        .unwrap();
    crate::assert_success(&run_out, "run pinned model");
    let cached = fs::read_dir(pinned_state.join("cache/recipes"))
        .into_iter()
        .flatten();
    let names: Vec<_> = cached.flatten().map(|e| e.file_name()).collect();
    assert!(
        !names
            .iter()
            .any(|n| n.to_string_lossy().ends_with("index.v2.json"))
    );
}

pub(crate) mod catalog;

pub(crate) mod serving;

pub fn wait_for_log_line(log: &Path, needle: &str) -> bool {
    for _ in 0..300 {
        if fs::read_to_string(log).is_ok_and(|t| t.lines().any(|l| l.contains(needle))) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

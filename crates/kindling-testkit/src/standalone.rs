use crate::kindling_bin;
use crate::{fake_tesserax_bin, pick_free_port, temp_state_dir};
use kindling::control::is_socket_reachable;
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

pub mod catalog;
pub mod serving;
static COUNTER: AtomicUsize = AtomicUsize::new(0);

pub struct ChildGuard(pub Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(self.0.id() as i32),
            nix::sys::signal::Signal::SIGTERM,
        );
        for _ in 0..125 {
            if let Ok(Some(_)) = self.0.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(40));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn sample_recipe(name: &str) -> String {
    format!(
        r#"name = "{name}"
about = "Phase 2 test recipe for {name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
max_model_len = 8192
slots = 2
"#
    )
}

fn mock_index() -> String {
    crate::recipe_index(
        None,
        &[r#"{
      "id": "demo-mac-m4",
      "path": "demo/mac-mini-m4/1x/base",
      "url": "https://github.com/kindlingai/recipes/tree/main/demo/mac-mini-m4/1x/base",
      "model": "demo",
      "hardware": "mac-mini-m4",
      "hardware_name": "Mac mini (M4)",
      "count": 1,
      "variant": "base",
      "status": "stable",
      "kindling": {
        "title": "Demo Mac",
        "tessera": { "backend": "metal" }
      }
    }"#],
    )
}

pub const MOCK_INDEX_V2: &str = r#"{"schema": "2.0.0", "repo": "kindlingai/recipes", "models": {"demo": {
  "schema": "2.0.0", "kind": "model", "model": {"id": "demo", "title": "Demo Model"},
  "base": {"min_tesserax": ">=0.8.5", "serve": {"served_model_name": "demo"}},
  "variants": [{"name": "bit400", "default": true, "status": "experimental"}]}}}"#;

pub async fn start_mock_recipes_http() -> (String, tokio::task::JoinHandle<()>) {
    crate::serve_recipes(
        mock_index(),
        Some(MOCK_INDEX_V2),
        &sample_recipe("demo-model"),
        "KINDLING_PORT=8080\n",
    )
    .await
}

pub fn profiled_recipe(name: &str) -> String {
    format!(
        "{}\n[profile.fast.serve]\ntask = \"embed\"\n",
        sample_recipe(name)
    )
}

pub fn wait_for_log_line(log: &Path, needle: &str) -> bool {
    for _ in 0..300 {
        if fs::read_to_string(log).is_ok_and(|t| t.lines().any(|l| l.contains(needle))) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

pub fn live_recipe(name: &str) -> String {
    format!(
        r#"name = "{name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[weights.extra]
asr = "kindlingai/{name}-asr@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "live"
served_model_name = "{name}"
"#
    )
}

/// Local recipes include v1 rows and a v2 model.
pub fn v2_repo(base: &Path) -> PathBuf {
    let repo = base.join("repo");
    fs::create_dir_all(repo.join("demo/rtx-5090/1x/exlr8")).unwrap();
    fs::write(repo.join("index.json"), mock_index()).unwrap();
    let toml = sample_recipe("demo-model");
    fs::write(repo.join("demo/rtx-5090/1x/exlr8/recipe.toml"), toml).unwrap();
    let doc: Value = serde_json::from_str(MOCK_INDEX_V2).unwrap();
    fs::write(
        repo.join("demo/model.json"),
        doc["models"]["demo"].to_string(),
    )
    .unwrap();
    fs::canonicalize(repo).unwrap()
}

/// Runs kindling on a fake engine, returning its calls.
fn run_v2(base: &Path, env: &[(&str, &str)], args: &[&str]) -> (std::process::Output, String) {
    let log = base.join(format!(
        "calls-{}.log",
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let out = Command::new(kindling_bin())
        .args(args)
        .arg("--state-dir")
        .arg(base.join("state"))
        .env("KINDLING_TESSERAX_BIN", fake_tesserax_bin())
        .env("FAKE_DUMP_ENV", &log)
        .env("KINDLING_RECIPES_REPO", base.join("repo"))
        .envs(env.iter().copied())
        .output()
        .unwrap();
    (out, fs::read_to_string(&log).unwrap_or_default())
}

fn v2_ids(out: &std::process::Output) -> Vec<String> {
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    rows.iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

pub async fn start_standalone(state_dir: &Path, proxy_port: u16) -> (ChildGuard, PathBuf) {
    let tesserax = fake_tesserax_bin();

    // Seed local.toml with a free test proxy port.
    fs::write(
        state_dir.join("local.toml"),
        format!("version = 1\n\n[settings]\nbind = \"127.0.0.1\"\nport = {proxy_port}\n"),
    )
    .unwrap();

    // Tokenless with unreachable Portal proves standalone auth-free operation.
    let child = Command::new(kindling_bin())
        .args(["system", "daemon", "run", "--state-dir"])
        .arg(state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .env("KINDLING_PORTAL_URL", "http://127.0.0.1:1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn standalone daemon");
    let daemon = ChildGuard(child);

    let sock = state_dir.join("control.sock");
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while !is_socket_reachable(&sock).await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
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
    assert!(
        serve_out.status.success(),
        "serve -d failed: {}",
        String::from_utf8_lossy(&serve_out.stderr)
    );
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
    assert!(
        logs_out.status.success(),
        "logs standalone-alpha failed: {}",
        String::from_utf8_lossy(&logs_out.stderr)
    );

    // `kindling stop standalone-alpha` removes it via control.sock.
    let stop_out = run_cli(state_dir, &["stop", "standalone-alpha", "--state-dir"]);
    assert!(
        stop_out.status.success(),
        "stop failed: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );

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
    let mut hf_set = Command::new(kindling_bin())
        .args(["models", "hf-token", "set", "--state-dir"])
        .arg(state_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    hf_set
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"hf_daemon_routed_token_555\n")
        .unwrap();
    let hf_set_out = hf_set.wait_with_output().unwrap();
    assert!(
        hf_set_out.status.success(),
        "hf-token set via daemon failed: {}",
        String::from_utf8_lossy(&hf_set_out.stderr)
    );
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
    let tesserax = fake_tesserax_bin();

    fs::write(
        state_dir.join("local.toml"),
        format!("version = 1\n\n[settings]\nbind = \"127.0.0.1\"\nport = {proxy_port}\n"),
    )
    .unwrap();

    // Legacy systemd/launchd invocation: `kindling run --state-dir <dir>` with non-TTY stdin.
    let child = Command::new(kindling_bin())
        .args(["run", "--state-dir"])
        .arg(state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn legacy kindling run");
    let daemon = ChildGuard(child);

    let sock = state_dir.join("control.sock");
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while !is_socket_reachable(&sock).await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(is_socket_reachable(&sock).await);
    daemon
}

pub fn run_once(base: &Path, state_dir: &Path) -> std::process::Output {
    let tesserax = fake_tesserax_bin();

    let recipe_file = base.join("oneshot.toml");
    fs::write(&recipe_file, sample_recipe("oneshot-model")).unwrap();

    Command::new(kindling_bin())
        .arg("run")
        .arg(&recipe_file)
        .arg("Hello from one-shot test")
        .arg("--state-dir")
        .arg(state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .output()
        .expect("run kindling run <model> <prompt>")
}

pub fn serve_profile(state_dir: &Path, recipe_file: &Path, log: &Path) {
    let out = Command::new(kindling_bin())
        .arg("serve")
        .arg(recipe_file)
        .args([
            "-d",
            "--profile",
            "fast",
            "--budget-gb",
            "8",
            "--default-reasoning-effort",
            "high",
            "--port",
        ])
        .arg(pick_free_port().to_string())
        .arg("--state-dir")
        .arg(state_dir)
        .arg("--tesserax")
        .arg(fake_tesserax_bin())
        .env("FAKE_DUMP_ENV", log)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "serve -d failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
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
    // The daemon must pass the profile to every verb.
    for verb in ["size", "fetch", "serve"] {
        assert!(
            wait_for_log_line(log, &format!("--profile fast {verb}")),
            "tesserax never ran `{verb}` with --profile fast: {:?}",
            fs::read_to_string(log)
        );
    }
    assert!(
        wait_for_log_line(log, "--default-reasoning-effort high"),
        "tesserax never received the reasoning effort: {:?}",
        fs::read_to_string(log)
    );
}

pub fn serve_live(
    recipe_file: &Path,
    state_dir: &Path,
    log: &Path,
    version: &str,
) -> std::process::Output {
    Command::new(kindling_bin())
        .arg("serve")
        .arg(recipe_file)
        .args(["-d", "--port"])
        .arg(pick_free_port().to_string())
        .arg("--state-dir")
        .arg(state_dir)
        .arg("--tesserax")
        .arg(fake_tesserax_bin())
        .env("FAKE_DUMP_ENV", log)
        .env("FAKE_VERSION", version)
        .output()
        .unwrap()
}

pub fn check_live(out: std::process::Output, state_dir: &Path, log: &Path) {
    assert!(
        out.status.success(),
        "serve -d failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let local = fs::read_to_string(state_dir.join("local.toml")).unwrap();
    assert!(local.contains("workload = \"live\""), "{local}");
    assert!(
        wait_for_log_line(log, " serve"),
        "tesserax serve never started: {:?}",
        fs::read_to_string(log)
    );
}

pub fn serve_command(
    recipe_file: &Path,
    state_dir: &Path,
    log: &Path,
    need_gib: u64,
    extra: &[&str],
) -> Command {
    let mut cmd = Command::new(kindling_bin());
    cmd.arg("serve")
        .arg(recipe_file)
        .args(["--profile", "fast", "--port"])
        .arg(pick_free_port().to_string())
        .args(extra)
        .arg("--state-dir")
        .arg(state_dir)
        .arg("--tesserax")
        .arg(fake_tesserax_bin())
        .env("FAKE_DUMP_ENV", log)
        .env("FAKE_NEED", (need_gib << 30).to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    cmd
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

pub fn linked_serve(
    recipe_file: &Path,
    state_dir: &Path,
    flags: [&str; 2],
) -> std::process::Output {
    Command::new(kindling_bin())
        .arg("serve")
        .arg(recipe_file)
        .arg("-d")
        .args(flags)
        .arg("--state-dir")
        .arg(state_dir)
        .env("KINDLING_PORTAL_URL", "http://127.0.0.1:1")
        .output()
        .unwrap()
}

pub fn list_legacy(state_dir: &Path, mock_url: &str, tesserax: &Path) {
    // `kindling recipes list --backend cuda --hardware geforce --json`
    let list_out = Command::new(kindling_bin())
        .args([
            "recipes",
            "list",
            "--repo",
            mock_url,
            "--backend",
            "cuda",
            "--hardware",
            "geforce",
            "--json",
            "--state-dir",
        ])
        .arg(state_dir)
        .env("KINDLING_TESSERAX_BIN", tesserax)
        .env("FAKE_VERSION", "0.8.3")
        .output()
        .unwrap();
    assert!(
        list_out.status.success(),
        "recipes list failed: {}",
        String::from_utf8_lossy(&list_out.stderr)
    );
    // The default fake engine is too old for v2.
    let listed: Value = serde_json::from_slice(&list_out.stdout).unwrap();
    let arr = listed.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "demo-rtx-5090");
}

pub fn check_index(state_dir: &Path, mock_url: &str, tesserax: &Path) {
    // index.v2.json is fetched and cached like index.json.
    let list_v2 = Command::new(kindling_bin())
        .args([
            "recipes",
            "list",
            "--repo",
            mock_url,
            "--json",
            "--state-dir",
        ])
        .arg(state_dir)
        .env("KINDLING_TESSERAX_BIN", tesserax)
        .env("FAKE_VERSION", "0.8.5")
        .output()
        .unwrap();
    let listed: Value = serde_json::from_slice(&list_v2.stdout).unwrap();
    let ids: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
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
    let show_out = Command::new(kindling_bin())
        .args([
            "recipes",
            "show",
            "demo-rtx-5090",
            "--repo",
            mock_url,
            "--json",
            "--state-dir",
        ])
        .arg(state_dir)
        .output()
        .unwrap();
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
    assert!(
        size_out.status.success(),
        "recipes size failed: {}",
        String::from_utf8_lossy(&size_out.stderr)
    );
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
    assert!(
        run_out.status.success(),
        "{}",
        String::from_utf8_lossy(&run_out.stderr)
    );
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

pub fn run_cli(state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(kindling_bin())
        .args(args)
        .arg(state_dir)
        .output()
        .unwrap()
}

pub fn standalone_paths(label: &str) -> (PathBuf, PathBuf) {
    let base = temp_state_dir(label);
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    (base, state_dir)
}

pub fn request_daemon_stop(state_dir: &Path) {
    let _ = Command::new(kindling_bin())
        .args(["system", "daemon", "stop", "--state-dir"])
        .arg(state_dir)
        .output();
}

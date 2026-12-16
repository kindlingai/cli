#![cfg(unix)]

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::control::is_socket_reachable;
use reqwest::Client;
use serde_json::Value;
use std::convert::Infallible;
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

static COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    // Keep path short so Unix control.sock fits well within sun_path limits.
    let dir = std::env::temp_dir().join(format!("kd-p2-{label}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn pick_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn kindling_bin() -> &'static str {
    env!("CARGO_BIN_EXE_kindling")
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN
        .get_or_init(|| {
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "test",
                "--offline",
                "--no-run",
                "--test",
                "fake_tesserax",
                "--message-format=json",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"));
            if cfg!(not(debug_assertions)) {
                cmd.arg("--release");
            }
            let output = cmd.output().expect("locate fake_tesserax");
            assert!(
                output.status.success(),
                "building fake_tesserax failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let Ok(val) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
                    && val
                        .get("target")
                        .and_then(|t| t.get("name"))
                        .and_then(|v| v.as_str())
                        == Some("fake_tesserax")
                    && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
                {
                    return PathBuf::from(exe);
                }
            }
            panic!("fake_tesserax executable not found");
        })
        .clone()
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(self.0.id() as i32),
            nix::sys::signal::Signal::SIGTERM,
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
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

const MOCK_INDEX_JSON: &str = r#"{
  "version": 1,
  "repo": "kindlingai/recipes",
  "hardware": {
    "rtx-5090": {
      "name": "RTX 5090",
      "unit": "GPU",
      "aliases": ["GeForce RTX 5090"]
    },
    "mac-mini-m4": {
      "name": "Mac mini (M4)",
      "unit": "Mac",
      "aliases": ["Apple M4"]
    }
  },
  "recipes": [
    {
      "id": "demo-rtx-5090",
      "path": "demo/rtx-5090/1x/exlr8",
      "url": "https://github.com/kindlingai/recipes/tree/main/demo/rtx-5090/1x/exlr8",
      "model": "demo",
      "hardware": "rtx-5090",
      "hardware_name": "RTX 5090",
      "count": 1,
      "variant": "exlr8",
      "status": "stable",
      "kindling": {
        "title": "Demo Model",
        "variant": "EXLR8",
        "tessera": { "backend": "cuda" }
      }
    },
    {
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
    }
  ]
}"#;

async fn start_mock_recipes_http() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let recipe_toml = sample_recipe("demo-model");
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let toml_copy = recipe_toml.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let t = toml_copy.clone();
                    async move {
                        let resp = match req.uri().path() {
                            "/main/index.json" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(MOCK_INDEX_JSON)))
                                .unwrap(),
                            "/main/demo/rtx-5090/1x/exlr8/recipe.toml" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(t)))
                                .unwrap(),
                            "/main/demo/rtx-5090/1x/exlr8/.env.example" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from("KINDLING_PORT=8080\n")))
                                .unwrap(),
                            "/main/demo/rtx-5090/1x/exlr8/README.md" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from("# Demo Recipe\n")))
                                .unwrap(),
                            _ => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::from("not found")))
                                .unwrap(),
                        };
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standalone_daemon_serve_detach_ps_logs_stop_and_portal_guard() {
    let base = temp_dir("daemon");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();

    // Seed local.toml with proxy port so daemon binds a free test port.
    fs::write(
        state_dir.join("local.toml"),
        format!("version = 1\n\n[settings]\nbind = \"127.0.0.1\"\nport = {proxy_port}\n"),
    )
    .unwrap();

    // Start standalone daemon (NO token, unreachable Portal URL to prove zero Portal auth needed).
    let child = Command::new(kindling_bin())
        .args(["system", "daemon", "run", "--state-dir"])
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .env("KINDLING_PORTAL_URL", "http://127.0.0.1:1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn standalone daemon");
    let mut daemon = ChildGuard(child);

    let sock = state_dir.join("control.sock");
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !is_socket_reachable(&sock).await {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        is_socket_reachable(&sock).await,
        "control.sock did not become reachable"
    );
    let sock_mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600, "user-mode control.sock must be 0600");

    // `kindling system daemon status --json`
    let ds = Command::new(kindling_bin())
        .args(["system", "daemon", "status", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(ds.status.success());
    let ds_json: Value = serde_json::from_slice(&ds.stdout).unwrap();
    assert_eq!(ds_json["running"], true);
    assert_eq!(ds_json["status"]["mode"], "standalone");
    assert_eq!(ds_json["status"]["linked"], false);

    // Write a local recipe file and serve it detached via `kindling serve -d`.
    let recipe_file = base.join("standalone-alpha.toml");
    fs::write(&recipe_file, sample_recipe("standalone-alpha")).unwrap();

    let serve_out = Command::new(kindling_bin())
        .args(["serve"])
        .arg(&recipe_file)
        .args(["-d", "--port"])
        .arg(proxy_port.to_string())
        .arg("--state-dir")
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        serve_out.status.success(),
        "serve -d failed: {}",
        String::from_utf8_lossy(&serve_out.stderr)
    );

    // Wait for OpenAI proxy `/v1/models` to list `standalone-alpha`.
    let http = Client::builder().no_proxy().build().unwrap();
    let models_url = format!("http://127.0.0.1:{proxy_port}/v1/models");
    let wait_deadline = Instant::now() + Duration::from_secs(15);
    let mut saw_model = false;
    while Instant::now() < wait_deadline {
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
    assert!(
        saw_model,
        "standalone-alpha never appeared on OpenAI proxy /v1/models"
    );

    // `kindling status --json` (and its `ps` alias) shows the running instance with model_name.
    let status_out = Command::new(kindling_bin())
        .args(["status", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let status_json: Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_json["running"], true);
    assert_eq!(status_json["mode"], "standalone");
    assert_eq!(
        status_json["instances"][0]["model_name"],
        "standalone-alpha"
    );
    assert_eq!(status_json["instances"][0]["state"], "running");

    // `kindling ps --json` alias returns the same unified status payload.
    let ps_out = Command::new(kindling_bin())
        .args(["ps", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(ps_out.status.success());
    let ps_json: Value = serde_json::from_slice(&ps_out.stdout).unwrap();
    assert_eq!(ps_json["running"], true);
    assert_eq!(ps_json["mode"], "standalone");
    assert_eq!(ps_json["instances"][0]["model_name"], "standalone-alpha");
    assert_eq!(ps_json["instances"][0]["state"], "running");

    // `kindling logs standalone-alpha` resolves by model name in standalone mode.
    let logs_out = Command::new(kindling_bin())
        .args(["logs", "standalone-alpha", "-n", "10", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        logs_out.status.success(),
        "logs standalone-alpha failed: {}",
        String::from_utf8_lossy(&logs_out.stderr)
    );

    // `kindling stop standalone-alpha` removes it via control.sock.
    let stop_out = Command::new(kindling_bin())
        .args(["stop", "standalone-alpha", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        stop_out.status.success(),
        "stop failed: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );

    let ps_after = Command::new(kindling_bin())
        .args(["ps", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    let ps_after_json: Value = serde_json::from_slice(&ps_after.stdout).unwrap();
    assert_eq!(ps_after_json["instances"].as_array().unwrap().len(), 0);

    // Once <state>/token exists (linked machine), `kindling serve -d` must refuse cleanly.
    fs::write(state_dir.join("token"), "kdm_linked_test\n").unwrap();
    let linked_serve = Command::new(kindling_bin())
        .args(["serve"])
        .arg(&recipe_file)
        .args(["-d", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!linked_serve.status.success());
    let stderr = String::from_utf8_lossy(&linked_serve.stderr);
    assert!(
        stderr.contains("Portal"),
        "expected Portal guidance on linked serve -d, got: {stderr}"
    );

    // `kindling models hf-token set|status|clear` works via control.sock even when linked,
    // and piped stdin stays silent (no interactive prompt on stderr).
    let mut hf_set = Command::new(kindling_bin())
        .args(["models", "hf-token", "set", "--state-dir"])
        .arg(&state_dir)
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

    let hf_status = Command::new(kindling_bin())
        .args(["models", "hf-token", "status", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(hf_status.status.success());
    let hf_status_json: Value = serde_json::from_slice(&hf_status.stdout).unwrap();
    assert_eq!(hf_status_json["configured"], true);
    assert!(!String::from_utf8_lossy(&hf_status.stdout).contains("555"));

    let hf_clear = Command::new(kindling_bin())
        .args(["models", "hf-token", "clear", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(hf_clear.status.success());
    assert!(!state_dir.join("hf_token").exists());

    // `kindling system daemon stop` shuts down the daemon cleanly.
    let daemon_stop = Command::new(kindling_bin())
        .args(["system", "daemon", "stop", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(daemon_stop.status.success());
    let status = daemon.0.wait().unwrap();
    assert!(status.success(), "daemon should exit cleanly on stop");
    assert!(!sock.exists(), "control.sock should be removed on shutdown");

    // `kindling status --json` works cleanly even when the daemon is stopped.
    let stopped_status = Command::new(kindling_bin())
        .args(["status", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(stopped_status.status.success());
    let stopped_json: Value = serde_json::from_slice(&stopped_status.stdout).unwrap();
    assert_eq!(stopped_json["running"], false);
    assert_eq!(stopped_json["mode"], "portal");
    assert_eq!(stopped_json["linked"], true);
    assert_eq!(stopped_json["instances"].as_array().unwrap().len(), 0);

    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn non_tty_zero_arg_kindling_run_remains_daemon_compatible() {
    let base = temp_dir("run-compat");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();

    fs::write(
        state_dir.join("local.toml"),
        format!("version = 1\n\n[settings]\nbind = \"127.0.0.1\"\nport = {proxy_port}\n"),
    )
    .unwrap();

    // Legacy systemd/launchd invocation: `kindling run --state-dir <dir>` with non-TTY stdin.
    let child = Command::new(kindling_bin())
        .args(["run", "--state-dir"])
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn legacy kindling run");
    let mut daemon = ChildGuard(child);

    let sock = state_dir.join("control.sock");
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !is_socket_reachable(&sock).await {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(is_socket_reachable(&sock).await);

    let stop = Command::new(kindling_bin())
        .args(["system", "daemon", "stop", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(stop.status.success());
    let _ = daemon.0.wait();
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recipes_cli_list_show_fetch_size_check_against_mock_http() {
    let base = temp_dir("recipes");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let tesserax = fake_tesserax_bin();
    let (mock_url, server_handle) = start_mock_recipes_http().await;

    // 1. `kindling recipes list --backend cuda --hardware geforce --json`
    let list_out = Command::new(kindling_bin())
        .args([
            "recipes",
            "list",
            "--repo",
            &mock_url,
            "--backend",
            "cuda",
            "--hardware",
            "geforce",
            "--json",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        list_out.status.success(),
        "recipes list failed: {}",
        String::from_utf8_lossy(&list_out.stderr)
    );
    let listed: Value = serde_json::from_slice(&list_out.stdout).unwrap();
    let arr = listed.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "demo-rtx-5090");

    // Cache file should be populated under <state>/cache/recipes/
    assert!(
        fs::read_dir(state_dir.join("cache/recipes"))
            .unwrap()
            .next()
            .is_some()
    );

    // 2. `kindling recipes show demo-rtx-5090 --json`
    let show_out = Command::new(kindling_bin())
        .args([
            "recipes",
            "show",
            "demo-rtx-5090",
            "--repo",
            &mock_url,
            "--json",
            "--state-dir",
        ])
        .arg(&state_dir)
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

    // 3. `kindling recipes fetch demo-rtx-5090 --out <out_dir>`
    let out_dir = base.join("fetched-recipe");
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(&out_dir)
        .args(["--repo", &mock_url, "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        fetch_out.status.success(),
        "recipes fetch failed: {}",
        String::from_utf8_lossy(&fetch_out.stderr)
    );
    assert!(out_dir.join("recipe.toml").is_file());
    assert!(out_dir.join(".env").is_file());
    assert!(out_dir.join("README.md").is_file());

    // 4. `kindling recipes check <out_dir>`
    let check_out = Command::new(kindling_bin())
        .args(["recipes", "check"])
        .arg(&out_dir)
        .output()
        .unwrap();
    assert!(check_out.status.success());
    assert!(String::from_utf8_lossy(&check_out.stdout).contains("ok (1 repo)"));

    // 5. `kindling recipes size <out_dir> --json --tesserax <fake>`
    let size_out = Command::new(kindling_bin())
        .args(["recipes", "size"])
        .arg(&out_dir)
        .args(["--json", "--state-dir"])
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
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

    server_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn recipes_fetch_with_history_from_local_git_repo() {
    let base = temp_dir("recipes-git");
    let repo_dir = base.join("repo");
    let state_dir = base.join("state");
    fs::create_dir_all(repo_dir.join("demo/rtx-5090/1x/exlr8")).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    fs::write(repo_dir.join("index.json"), MOCK_INDEX_JSON).unwrap();
    fs::write(
        repo_dir.join("demo/rtx-5090/1x/exlr8/recipe.toml"),
        sample_recipe("demo-model"),
    )
    .unwrap();
    fs::write(
        repo_dir.join("demo/rtx-5090/1x/exlr8/.env.example"),
        "FOO=bar\n",
    )
    .unwrap();

    let run_git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(&repo_dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&["init", "-b", "main"]);
    run_git(&["add", "."]);
    run_git(&["commit", "-m", "initial recipe"]);

    let out_dir = base.join("fetched-history");
    let fetch_out = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo-rtx-5090", "--out"])
        .arg(&out_dir)
        .args(["--history", "--repo"])
        .arg(&repo_dir)
        .arg("--state-dir")
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        fetch_out.status.success(),
        "recipes fetch --history failed: {}",
        String::from_utf8_lossy(&fetch_out.stderr)
    );
    assert!(out_dir.join(".git").is_dir());
    assert!(out_dir.join("recipe.toml").is_file());
    assert!(out_dir.join(".env").is_file());

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn models_cli_ls_pull_rm_and_hf_token_and_doctor_json() {
    let base = temp_dir("models-doc");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let tesserax = fake_tesserax_bin();

    // Seed cached weights across weights/ and loader/models/
    let w_alpha = state_dir.join("weights/kindlingai/alpha");
    fs::create_dir_all(&w_alpha).unwrap();
    fs::write(w_alpha.join("shard.bin"), vec![0u8; 4096]).unwrap();

    let l_beta = state_dir.join("loader/models/kindlingai--beta");
    fs::create_dir_all(&l_beta).unwrap();
    fs::write(l_beta.join("shard.bin"), vec![0u8; 2048]).unwrap();

    // 1. `kindling models ls --json`
    let ls_out = Command::new(kindling_bin())
        .args(["models", "ls", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(ls_out.status.success());
    let models: Value = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert_eq!(models.as_array().unwrap().len(), 2);

    // 2. `kindling models pull <recipe.toml>`
    let recipe_file = base.join("pull-recipe.toml");
    fs::write(&recipe_file, sample_recipe("pull-demo")).unwrap();
    let pull_out = Command::new(kindling_bin())
        .args(["models", "pull"])
        .arg(&recipe_file)
        .args(["--state-dir"])
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .output()
        .unwrap();
    assert!(
        pull_out.status.success(),
        "models pull failed: {}",
        String::from_utf8_lossy(&pull_out.stderr)
    );

    // 3. `kindling models rm kindlingai/alpha`
    let rm_out = Command::new(kindling_bin())
        .args(["models", "rm", "kindlingai/alpha", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(rm_out.status.success());
    assert!(!w_alpha.exists());

    // 4. `kindling models hf-token set|status|clear`
    let set_out = Command::new(kindling_bin())
        .args([
            "models",
            "hf-token",
            "set",
            "--token",
            "hf_super_secret_token_987",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(set_out.status.success());
    let tok_mode = fs::metadata(state_dir.join("hf_token"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(tok_mode, 0o600);

    let st_out = Command::new(kindling_bin())
        .args(["models", "hf-token", "status", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(st_out.status.success());
    let st_json: Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(st_json["configured"], true);
    assert!(!String::from_utf8_lossy(&st_out.stdout).contains("987"));

    let clr_out = Command::new(kindling_bin())
        .args(["models", "hf-token", "clear", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(clr_out.status.success());
    assert!(!state_dir.join("hf_token").exists());

    // Without --token, set reads the token from stdin.
    let mut child = Command::new(kindling_bin())
        .args(["models", "hf-token", "set", "--state-dir"])
        .arg(&state_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"hf_stdin_token\n")
        .unwrap();
    assert!(child.wait_with_output().unwrap().status.success());
    assert_eq!(
        fs::read(state_dir.join("hf_token")).unwrap(),
        b"hf_stdin_token\n"
    );

    // 5. `kindling doctor --json` and `kindling hw --json`
    for subcmd in ["doctor", "hw"] {
        let doc_out = Command::new(kindling_bin())
            .args([subcmd, "--json", "--state-dir"])
            .arg(&state_dir)
            .arg("--tesserax")
            .arg(&tesserax)
            .output()
            .unwrap();
        assert!(
            doc_out.status.success(),
            "{subcmd} --json failed: {}",
            String::from_utf8_lossy(&doc_out.stderr)
        );
        let doc_json: Value = serde_json::from_slice(&doc_out.stdout).unwrap();
        assert_eq!(doc_json["os"], std::env::consts::OS);
        assert_eq!(doc_json["arch"], std::env::consts::ARCH);
        assert_eq!(doc_json["device"]["backend"], "cuda");
        assert_eq!(doc_json["hf_token_configured"], true);
        assert!(doc_json["components"].is_array());
        assert!(doc_json["install_origin"].is_string());
        assert!(doc_json["daemon"].is_object());
        assert!(doc_json["tips"].is_array());
    }

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn run_with_model_and_prompt_executes_one_shot_against_fake_tesserax() {
    let base = temp_dir("run-oneshot");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let tesserax = fake_tesserax_bin();

    let recipe_file = base.join("oneshot.toml");
    fs::write(&recipe_file, sample_recipe("oneshot-model")).unwrap();

    let out = Command::new(kindling_bin())
        .arg("run")
        .arg(&recipe_file)
        .arg("Hello from one-shot test")
        .arg("--state-dir")
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
        .output()
        .expect("run kindling run <model> <prompt>");
    assert!(
        out.status.success(),
        "kindling run <model> <prompt> failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let _ = fs::remove_dir_all(&base);
}

fn profiled_recipe(name: &str) -> String {
    format!(
        "{}\n[profile.fast.serve]\ntask = \"embed\"\n",
        sample_recipe(name)
    )
}

fn wait_for_log_line(log: &std::path::Path, needle: &str) -> bool {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if fs::read_to_string(log).is_ok_and(|t| t.lines().any(|l| l.contains(needle))) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

#[cfg(target_os = "linux")]
#[test]
fn logs_without_daemon_file_or_journal_points_to_foreground_output() {
    let dir = temp_dir("no-journal");
    let out = Command::new(kindling_bin())
        .args(["logs", "--state-dir"])
        .arg(&dir)
        .env("PATH", &dir)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("journalctl"), "{err}");
    assert!(err.contains("kindling system daemon run"), "{err}");
    assert!(err.contains("kindling logs <id>"), "{err}");
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn detached_serve_rejects_non_loopback_before_resolving_recipe() {
    let state_dir = temp_dir("lan");
    let out = Command::new(kindling_bin())
        .arg("serve")
        .arg(state_dir.join("missing.toml"))
        .args(["-d", "--host", "0.0.0.0", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--host 127.0.0.1"), "{err}");
    assert!(!state_dir.join("local.toml").exists());
    let _ = fs::remove_dir_all(state_dir);
}

#[test]
fn detached_serve_without_daemon_keeps_profile_budget_and_workload() {
    let base = temp_dir("detach-profile");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let log = base.join("argv.log");
    let recipe_file = base.join("prof.toml");
    fs::write(&recipe_file, profiled_recipe("prof-alpha")).unwrap();

    let out = Command::new(kindling_bin())
        .arg("serve")
        .arg(&recipe_file)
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
        .arg(&state_dir)
        .arg("--tesserax")
        .arg(fake_tesserax_bin())
        .env("FAKE_DUMP_ENV", &log)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "serve -d failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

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

    // The daemon must hand the profile to size, fetch and serve.
    for verb in ["size", "fetch", "serve"] {
        assert!(
            wait_for_log_line(&log, &format!("--profile fast {verb}")),
            "tesserax never ran `{verb}` with --profile fast: {:?}",
            fs::read_to_string(&log)
        );
    }
    assert!(
        wait_for_log_line(&log, "--default-reasoning-effort high"),
        "tesserax never received the reasoning effort: {:?}",
        fs::read_to_string(&log)
    );

    let _ = Command::new(kindling_bin())
        .args(["system", "daemon", "stop", "--state-dir"])
        .arg(&state_dir)
        .output();
    let _ = fs::remove_dir_all(&base);
}

fn live_recipe(name: &str) -> String {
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

#[test]
fn detached_live_serve_needs_engine_0_8_0_and_enables_realtime_locally() {
    let base = temp_dir("detach-live");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let log = base.join("argv.log");
    let recipe_file = base.join("live.toml");
    fs::write(&recipe_file, live_recipe("live-alpha")).unwrap();
    let serve = |version: &str| {
        Command::new(kindling_bin())
            .arg("serve")
            .arg(&recipe_file)
            .args(["-d", "--port"])
            .arg(pick_free_port().to_string())
            .arg("--state-dir")
            .arg(&state_dir)
            .arg("--tesserax")
            .arg(fake_tesserax_bin())
            .env("FAKE_DUMP_ENV", &log)
            .env("FAKE_VERSION", version)
            .output()
            .unwrap()
    };

    // An older installed engine must be refused even when the compiled-in pin supports live.
    let out = serve("0.7.7");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{err}");
    assert!(err.contains("0.8.0"), "{err}");
    assert!(!state_dir.join("local.toml").exists());

    let out = serve("0.8.0");
    assert!(
        out.status.success(),
        "serve -d failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let local = fs::read_to_string(state_dir.join("local.toml")).unwrap();
    assert!(local.contains("workload = \"live\""), "{local}");
    assert!(
        wait_for_log_line(&log, " serve"),
        "tesserax serve never started: {:?}",
        fs::read_to_string(&log)
    );

    let _ = Command::new(kindling_bin())
        .args(["system", "daemon", "stop", "--state-dir"])
        .arg(&state_dir)
        .output();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn foreground_serve_checks_fit_before_tesserax_serve() {
    let base = temp_dir("preflight");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let log = base.join("argv.log");
    let recipe_file = base.join("big.toml");
    fs::write(&recipe_file, profiled_recipe("big-model")).unwrap();
    let serve = |need_gib: u64, extra: &[&str]| {
        let mut cmd = Command::new(kindling_bin());
        cmd.arg("serve")
            .arg(&recipe_file)
            .args(["--profile", "fast", "--port"])
            .arg(pick_free_port().to_string())
            .args(extra)
            .arg("--state-dir")
            .arg(&state_dir)
            .arg("--tesserax")
            .arg(fake_tesserax_bin())
            .env("FAKE_DUMP_ENV", &log)
            .env("FAKE_NEED", (need_gib << 30).to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        cmd
    };

    // 200 GiB needed on a fake device with 100 GiB free: refused before `serve` or `fetch`.
    let out = serve(200, &[]).output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("needs 200.00 GiB"), "{stderr}");
    // Over an explicit budget even though the device has room.
    let out = serve(10, &["--budget-gb", "4"]).output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("4.00 GiB budget"), "{stderr}");
    let argv = fs::read_to_string(&log).unwrap();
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

    // A fitting recipe passes the preflight and then starts `serve` with the same profile.
    let _child = ChildGuard(serve(10, &["--budget-gb", "16"]).spawn().unwrap());
    assert!(
        wait_for_log_line(&log, "--profile fast serve"),
        "serve never started"
    );

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn portal_linked_detached_serve_rejects_flags_portal_cannot_honor() {
    let base = temp_dir("portal-reject");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::write(state_dir.join("token"), "kdm_linked_test\n").unwrap();
    let recipe_file = base.join("prof.toml");
    fs::write(&recipe_file, profiled_recipe("prof-beta")).unwrap();

    for flags in [
        ["--budget-gb", "4"],
        ["--repo", "owner/recipes"],
        ["--ref", "main"],
    ] {
        let out = Command::new(kindling_bin())
            .arg("serve")
            .arg(&recipe_file)
            .arg("-d")
            .args(flags)
            .arg("--state-dir")
            .arg(&state_dir)
            .env("KINDLING_PORTAL_URL", "http://127.0.0.1:1")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success());
        assert!(
            stderr.contains(&format!("`{}` is not supported", flags[0])),
            "{stderr}"
        );
    }
    let _ = fs::remove_dir_all(&base);
}

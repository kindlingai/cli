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
use serde_json::{Value, json};
use std::convert::Infallible;
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;

static COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    // Short path keeps control.sock within sun_path limits.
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
                "-p",
                "kindling-components",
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

const MOCK_INDEX_V2: &str = r#"{"schema": "2.0.0", "repo": "kindlingai/recipes", "models": {"demo": {
  "schema": "2.0.0", "kind": "model", "model": {"id": "demo", "title": "Demo Model"},
  "base": {"min_tesserax": ">=0.8.5", "serve": {"served_model_name": "demo"}},
  "variants": [{"name": "bit400", "default": true, "status": "experimental"}]}}}"#;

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
                            "/main/index.v2.json" => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(MOCK_INDEX_V2)))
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

fn profiled_recipe(name: &str) -> String {
    format!(
        "{}\n[profile.fast.serve]\ntask = \"embed\"\n",
        sample_recipe(name)
    )
}

fn wait_for_log_line(log: &std::path::Path, needle: &str) -> bool {
    for _ in 0..300 {
        if fs::read_to_string(log).is_ok_and(|t| t.lines().any(|l| l.contains(needle))) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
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

/// Local recipes repo: v1 rows and a v2 `demo` model.
fn v2_repo(base: &std::path::Path) -> PathBuf {
    let repo = base.join("repo");
    fs::create_dir_all(repo.join("demo/rtx-5090/1x/exlr8")).unwrap();
    fs::write(repo.join("index.json"), MOCK_INDEX_JSON).unwrap();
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
fn run_v2(
    base: &std::path::Path,
    env: &[(&str, &str)],
    args: &[&str],
) -> (std::process::Output, String) {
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

mod catalog_test;
mod standalone_test;

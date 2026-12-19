use crate::kindling_bin;
use crate::{fake_tesserax_bin, pick_free_port, temp_state_dir};
use serde_json::Value;
use std::fs;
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

pub fn sample_recipe(name: &str) -> String {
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
pub fn run_v2(base: &Path, env: &[(&str, &str)], args: &[&str]) -> (std::process::Output, String) {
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

pub async fn spawn_local(state_dir: &Path, proxy_port: u16, legacy: bool) -> (ChildGuard, PathBuf) {
    use kindling_commands::control::is_socket_reachable;
    let tesserax = fake_tesserax_bin();

    // Seed local.toml with a free test proxy port.
    fs::write(
        state_dir.join("local.toml"),
        format!("version = 1\n\n[settings]\nbind = \"127.0.0.1\"\nport = {proxy_port}\n"),
    )
    .unwrap();

    let mut cmd = Command::new(kindling_bin());
    if !legacy {
        cmd.args(["system", "daemon"])
            .env("KINDLING_PORTAL_URL", "http://127.0.0.1:1");
    }
    let child = cmd
        .args(["run", "--state-dir"])
        .arg(state_dir)
        .arg("--tesserax")
        .arg(&tesserax)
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
    (daemon, sock)
}

pub fn pipe_hf(state_dir: &Path, input: &[u8], stderr: Stdio) -> std::process::Output {
    use std::io::Write;
    let mut child = Command::new(kindling_bin())
        .args(["models", "hf-token", "set", "--state-dir"])
        .arg(state_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(stderr)
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
}

pub fn recipe_list(
    state_dir: &Path,
    url: &str,
    bin: &Path,
    version: &str,
    filters: &[&str],
) -> std::process::Output {
    Command::new(kindling_bin())
        .args(["recipes", "list", "--repo", url])
        .args(filters)
        .args(["--json", "--state-dir"])
        .arg(state_dir)
        .env("KINDLING_TESSERAX_BIN", bin)
        .env("FAKE_VERSION", version)
        .output()
        .unwrap()
}

pub fn profile_command(state_dir: &Path, recipe_file: &Path, log: &Path) -> Command {
    let mut cmd = Command::new(kindling_bin());
    cmd.arg("serve")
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
        .env("FAKE_DUMP_ENV", log);
    cmd
}

use super::*;

/// Polls `ps --json` until one instance runs.
async fn wait_running(state_dir: &std::path::Path) -> Value {
    for _ in 0..150 {
        let out = run_cli(state_dir, &["ps", "--json", "--state-dir"]);
        if let Ok(ps) = serde_json::from_slice::<Value>(&out.stdout)
            && ps["instances"][0]["state"] == "running"
        {
            return ps;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for running instance");
}

pub fn check_lists(base: &std::path::Path, repo: &std::path::Path, new: &[(&str, &str)]) {
    let git = |args: &[&str]| {
        let mut git = Command::new("git");
        git.args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args);
        assert!(git.current_dir(repo).status().unwrap().success());
    };
    git(&["init", "-q"]);
    git(&["add", "-A"]);
    git(&["commit", "-qm", "v1 only"]);

    // No index.v2.json yet: v1 rows list, no error.
    let (out, _) = run_v2(base, new, &["recipes", "list", "--json"]);
    assert_eq!(v2_ids(&out), ["demo-rtx-5090", "demo-mac-m4"]);
    fs::write(repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    let (out, _) = run_v2(base, new, &["recipes", "list", "--json"]);
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        (&rows[0]["id"], &rows[0]["schema"]),
        (&json!("demo"), &json!(2))
    );
    assert_eq!(
        (&rows[0]["hardware"], &rows[0]["count"]),
        (&json!(""), &json!(0))
    );
    // Hardware filters and an explicit ref hide the v2 row.
    let (out, _) = run_v2(
        base,
        new,
        &["recipes", "list", "--json", "--backend", "cuda"],
    );
    assert_eq!(v2_ids(&out), ["demo-rtx-5090"]);
    let (out, _) = run_v2(base, new, &["recipes", "list", "--json", "--ref", "HEAD"]);
    assert_eq!(v2_ids(&out), ["demo-rtx-5090", "demo-mac-m4"]);
}

pub fn run_variant(base: &std::path::Path, repo: &std::path::Path, new: &[(&str, &str)]) {
    let dir = repo.join("demo").display().to_string();
    let run = ["run", "demo", "hi", "--variant", "bit300", "--slots", "2"];
    let (out, calls) = run_v2(base, new, &run);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("demo: class cuda-sm_12x-128g, variant bit300, KV fp8"),
        "{err}"
    );
    let ask = format!("--recipe {dir} --variant bit300 --slots 2 recipe --json");
    assert!(calls.contains(&ask), "{calls}");
    let serve = calls.lines().find(|l| l.contains(" serve ")).unwrap();
    assert!(serve.starts_with(&format!("--recipe {dir} --variant bit300 serve")));
    assert!(serve.contains("--slots 2"), "{serve}");
}

pub fn run_refusals(base: &std::path::Path, new: &[(&str, &str)]) {
    let no_fit = [("FAKE_VERSION", "0.8.5"), ("FAKE_RECIPE_FITS", "0")];
    let (out, calls) = run_v2(base, &no_fit, &["run", "demo", "hi"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("could not select a variant on cuda-sm_12x-128g"),
        "{err}"
    );
    assert!(err.contains("upgrade tesserax (have 0.8.5, min_tesserax >=9.0.0)"));
    assert!(!out.status.success() && !calls.contains(" serve"));

    let (out, _) = run_v2(base, new, &["run", "demo", "hi", "--profile", "x"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("with --variant, not --profile"));
}

pub fn check_lookup(base: &std::path::Path, new: &[(&str, &str)]) {
    // Older engine: today's v1 lookup, which lacks a `demo` id.
    let old = [("FAKE_VERSION", "0.8.4")];
    let (out, calls) = run_v2(base, &old, &["run", "demo", "hi"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("no recipe `demo`"));
    assert!(!calls.contains("recipe --json"));

    // A pinned Hugging Face ref skips the version probe.
    let pinned = "kindlingai/demo-model@0123456789abcdef0123456789abcdef01234567";
    let (out, calls) = run_v2(base, new, &["run", pinned, "hi"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!calls.contains("--version"), "{calls}");
}

pub fn doctor_class(base: &std::path::Path, new: &[(&str, &str)]) {
    let (out, _) = run_v2(base, new, &["doctor", "--model", "demo"]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains("Class: cuda-sm_12x-128g (RAM step 128 GiB)"),
        "{text}"
    );
    assert!(
        text.contains("Model demo: variant bit400 (default), KV fp8"),
        "{text}"
    );
    assert!(
        text.contains("  layer official:cuda/sm_12* (measured)"),
        "{text}"
    );
    let (out, _) = run_v2(base, new, &["doctor", "--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    let class = (report["class"].as_str(), report["ram_step"].as_u64());
    assert_eq!(class, (Some("cuda-sm_12x-128g"), Some(128)));
    assert!(report.get("model").is_none());
}

pub fn doctor_tips(base: &std::path::Path, new: &[(&str, &str)]) {
    // A failing or hung engine leaves a tip.
    for (env, tip) in [
        (("FAKE_RECIPE_FAIL", "1"), "could not resolve"),
        (
            ("FAKE_RECIPE_DELAY_MS", "8000"),
            "timed out resolving `demo`",
        ),
    ] {
        let (out, _) = run_v2(base, &[new[0], env], &["doctor", "--model", "demo"]);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && text.contains(tip), "{text}");
    }
}

pub fn serve_refusals(base: &std::path::Path, new: &[(&str, &str)]) {
    // Refusals happen before any daemon is involved.
    let (out, calls) = run_v2(base, &[("FAKE_VERSION", "0.8.4")], &["serve", "demo", "-d"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("no recipe `demo`"));
    assert!(!calls.contains(" recipe"), "{calls}");
    let (out, _) = run_v2(base, new, &["serve", "demo", "-d", "--profile", "x"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("which has no profiles: drop --profile"));
    let no_fit = [new[0], ("FAKE_RECIPE_FITS", "0")];
    let (out, _) = run_v2(base, &no_fit, &["serve", "demo", "-d"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("could not select a variant on cuda-sm_12x-128g"),
        "{err}"
    );
    assert!(err.contains("upgrade tesserax (have 0.8.5, min_tesserax >=9.0.0)"));
    // `--budget-gb` caps the room the engine picks in.
    let budget = ["serve", "demo", "-d", "--budget-gb", "8"];
    let (_, calls) = run_v2(base, &no_fit, &budget);
    assert!(calls.contains(" recipe --json --vram-gib 8\n"), "{calls}");
}

pub fn discrete_lookup(base: &std::path::Path, new: &[(&str, &str)]) {
    // A discrete GPU keeps today's v1 lookup.
    let discrete = json!({
        "os": "linux", "arch": "x86_64", "device": "Fake GPU 32GB", "backend": "cuda",
        "device_arch": "sm_120", "shares_host_memory": false, "device_memory_gb": 32.0,
        "device_free_gb": 30.0, "host_memory_gb": 64.0, "host_available_gb": 60.0,
        "class": "cuda-sm_12x-32g", "ram_step": 32
    })
    .to_string();
    let env = [new[0], ("FAKE_MACHINE", discrete.as_str())];
    let (out, calls) = run_v2(base, &env, &["serve", "demo", "-d"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("no recipe `demo`"));
    assert!(!calls.contains(" recipe"), "{calls}");
}

pub async fn wait_socket(state_dir: &Path, is_socket_reachable: impl AsyncFn(&Path) -> bool) {
    let sock = state_dir.join("control.sock");
    for _ in 0..200 {
        if is_socket_reachable(&sock).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn serve_resolved(
    base: &std::path::Path,
    repo: &std::path::Path,
    port: &str,
    new: &[(&str, &str)],
) {
    let serve = ["serve", "demo", "-d", "--port", port, "--slots", "2"];
    let (out, calls) = run_v2(base, new, &serve);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("demo: class cuda-sm_12x-128g, variant bit400, KV fp8"),
        "{err}"
    );
    // One engine call uses requested slots and the admission limit.
    let dir = repo.join("demo").display().to_string();
    let asks: Vec<&str> = calls.lines().filter(|l| l.contains(" recipe")).collect();
    // min(device free, host available) is 100 GiB. Reserve 2 GiB.
    let ask = format!("--recipe {dir} --slots 2 recipe --json --vram-gib 98");
    assert_eq!(asks, [ask]);
    assert!(
        !calls.contains(" serve"),
        "the daemon spawns the engine: {calls}"
    );
}

pub fn check_spawn(daemon_calls: &std::path::Path, state_dir: &std::path::Path) {
    let spawned = fs::read_to_string(daemon_calls).unwrap();
    let serve_line = spawned.lines().find(|l| l.contains(" serve ")).unwrap();
    for knob in [
        "--max-model-len 32768",
        "--slots 2",
        "--kv-cache-tokens 65536",
    ] {
        assert!(serve_line.contains(knob), "{serve_line}");
    }

    let logs = run_cli(state_dir, &["logs", "demo", "-n", "5", "--state-dir"]);
    assert!(
        logs.status.success(),
        "{}",
        String::from_utf8_lossy(&logs.stderr)
    );
}

pub fn start_daemon(
    state_dir: &std::path::Path,
    daemon_calls: &std::path::Path,
    env: &[(&str, &str)],
) -> ChildGuard {
    let child = Command::new(kindling_bin())
        .args(["system", "daemon", "run", "--state-dir"])
        .arg(state_dir)
        .arg("--tesserax")
        .arg(fake_tesserax_bin())
        .env("KINDLING_PORTAL_URL", "http://127.0.0.1:1")
        .env("FAKE_DUMP_ENV", daemon_calls)
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    ChildGuard(child)
}

fn stored(state_dir: &std::path::Path, key: &str) -> toml::Value {
    let raw = fs::read_to_string(state_dir.join("local.toml")).unwrap();
    let cfg: toml::Table = raw.parse().unwrap();
    let instances = cfg["instances"].as_array().unwrap();
    assert_eq!(instances.len(), 1, "{raw}");
    instances[0]
        .get(key)
        .cloned()
        .unwrap_or(toml::Value::from(""))
}

pub async fn check_stored(state_dir: &std::path::Path) -> toml::Value {
    let ps = wait_running(state_dir).await;
    assert_eq!(ps["instances"][0]["model_name"], "demo");
    // Store the engine's chosen recipe, knobs and need.
    assert_eq!(
        stored(state_dir, "budget_bytes").as_integer(),
        Some(98 << 30)
    );
    assert_eq!(stored(state_dir, "profile").as_str(), Some(""));
    let recipe: toml::Table = stored(state_dir, "recipe_toml")
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let serve = recipe["serve"].as_table().unwrap();
    for (key, want) in [
        ("kv_dtype", toml::Value::from("fp8")),
        ("slots", toml::Value::from(4)),
        ("kv_cache_tokens", toml::Value::from(65536)),
        ("mtp", toml::Value::from(3)),
        ("manifest", toml::Value::from("bit400")),
    ] {
        assert_eq!(serve[key], want, "{recipe}");
    }
    assert_eq!(
        recipe["config"]["generation_config.json"]["top_p"].as_float(),
        Some(0.95)
    );
    assert!(!recipe.contains_key("about"), "nulls are dropped: {recipe}");

    stored(state_dir, "id")
}

fn stop(state_dir: &std::path::Path, args: &[&str]) {
    let out = Command::new(kindling_bin())
        .args(args)
        .arg("--state-dir")
        .arg(state_dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

pub async fn restart_offline(
    base: &std::path::Path,
    state_dir: &std::path::Path,
    repo: &std::path::Path,
    daemon_calls: &std::path::Path,
    daemon: &mut ChildGuard,
) -> ChildGuard {
    stop(state_dir, &["system", "daemon", "stop"]);
    daemon.0.wait().unwrap();
    let offline = base.join("repo-offline");
    fs::rename(repo, &offline).unwrap();
    let _daemon = start_daemon(state_dir, daemon_calls, &[("FAKE_RECIPE_FAIL", "1")]);
    let ps = wait_running(state_dir).await;
    assert_eq!(ps["instances"][0]["model_name"], "demo");
    fs::rename(&offline, repo).unwrap();
    _daemon
}

pub async fn replace_kv(
    base: &std::path::Path,
    state_dir: &std::path::Path,
    port: &str,
    new: &[(&str, &str)],
    id: toml::Value,
) {
    // Relaunching with less KV replaces it. `size` sets the budget.
    let again = [
        "serve",
        "demo",
        "-d",
        "--port",
        port,
        "--kv-cache-tokens",
        "1000",
    ];
    let (out, _) = run_v2(base, new, &again);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stored(state_dir, "id"), id);
    assert_eq!(stored(state_dir, "budget_bytes").as_integer(), Some(0));
    assert_eq!(
        stored(state_dir, "knobs")["kv_cache_tokens"].as_integer(),
        Some(1000)
    );
    wait_running(state_dir).await;
}

pub fn stop_demo(state_dir: &std::path::Path) {
    stop(state_dir, &["stop", "demo"]);
    let out = run_cli(state_dir, &["ps", "--json", "--state-dir"]);
    let ps: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ps["instances"].as_array().unwrap().len(), 0);
    stop(state_dir, &["system", "daemon", "stop"]);
}

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_serve_lifecycle() {
    let (base, state_dir) = standalone_paths("daemon");
    let proxy_port = pick_free_port();
    let (mut daemon, sock) = start_standalone(&state_dir, proxy_port).await;
    daemon_status(&state_dir);
    let recipe_file = serve_alpha(&base, &state_dir, proxy_port);
    wait_alpha(proxy_port).await;
    for command in ["status", "ps"] {
        check_alpha(&state_dir, command);
    }
    stop_alpha(&state_dir);
    reject_linked(&state_dir, &recipe_file);
    daemon_token(&state_dir);
    stop_daemon(&state_dir, &mut daemon, &sock);
    stopped_status(&state_dir);
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn bare_run_compatible() {
    let (base, state_dir) = standalone_paths("run-compat");
    let proxy_port = pick_free_port();
    let mut daemon = start_legacy(&state_dir, proxy_port).await;
    let stop = run_cli(&state_dir, &["system", "daemon", "stop", "--state-dir"]);
    assert!(stop.status.success());
    let _ = daemon.0.wait();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn one_shot_run() {
    let (base, state_dir) = standalone_paths("run-oneshot");
    let out = run_once(&base, &state_dir);
    assert!(
        out.status.success(),
        "kindling run <model> <prompt> failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = fs::remove_dir_all(&base);
}

#[cfg(target_os = "linux")]
#[test]
fn logs_suggest_foreground() {
    let dir = temp_state_dir("no-journal");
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
fn detach_rejects_nonloopback() {
    let state_dir = temp_state_dir("lan");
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
fn detach_keeps_profile() {
    let (base, state_dir) = standalone_paths("detach-profile");
    let log = base.join("argv.log");
    let recipe_file = base.join("prof.toml");
    fs::write(&recipe_file, profiled_recipe("prof-alpha")).unwrap();
    serve_profile(&state_dir, &recipe_file, &log);
    stored_profile(&state_dir);
    profile_verbs(&log);
    request_daemon_stop(&state_dir);
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn detached_live_realtime() {
    let (base, state_dir) = standalone_paths("detach-live");
    let log = base.join("argv.log");
    let recipe_file = base.join("live.toml");
    fs::write(&recipe_file, live_recipe("live-alpha")).unwrap();

    // Old installed engines are refused despite a newer compiled pin.
    let out = serve_live(&recipe_file, &state_dir, &log, "0.7.7");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{err}");
    assert!(err.contains("0.8.0"), "{err}");
    assert!(!state_dir.join("local.toml").exists());
    let out = serve_live(&recipe_file, &state_dir, &log, "0.8.0");
    check_live(out, &state_dir, &log);
    request_daemon_stop(&state_dir);
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn foreground_checks_fit() {
    let (base, state_dir) = standalone_paths("preflight");
    let log = base.join("argv.log");
    let recipe_file = base.join("big.toml");
    fs::write(&recipe_file, profiled_recipe("big-model")).unwrap();
    let serve = |need, extra: &[&str]| serve_command(&recipe_file, &state_dir, &log, need, extra);

    // 200 GiB need, 100 free: refused before serve/fetch.
    let out = serve(200, &[]).output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("needs 200.00 GiB"), "{stderr}");
    // Over an explicit budget even though the device has room.
    let out = serve(10, &["--budget-gb", "4"]).output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("4.00 GiB budget"), "{stderr}");
    check_preflight(&log);

    // A fitting recipe then starts `serve` with that profile.
    let _child = ChildGuard(serve(10, &["--budget-gb", "16"]).spawn().unwrap());
    assert!(
        wait_for_log_line(&log, "--profile fast serve"),
        "serve never started"
    );
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn linked_rejects_flags() {
    let (base, state_dir) = standalone_paths("portal-reject");
    fs::write(state_dir.join("token"), "kdm_linked_test\n").unwrap();
    let recipe_file = base.join("prof.toml");
    fs::write(&recipe_file, profiled_recipe("prof-beta")).unwrap();
    for flags in [
        ["--budget-gb", "4"],
        ["--repo", "owner/recipes"],
        ["--ref", "main"],
    ] {
        let out = linked_serve(&recipe_file, &state_dir, flags);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success());
        assert!(
            stderr.contains(&format!("`{}` is not supported", flags[0])),
            "{stderr}"
        );
    }
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn v2_run_resolves() {
    let base = temp_state_dir("v2-run");
    let repo = v2_repo(&base);
    let new = [("FAKE_VERSION", "v0.8.5")];
    check_lists(&base, &repo, &new);
    run_variant(&base, &repo, &new);
    run_refusals(&base, &new);
    check_lookup(&base, &new);
    doctor_class(&base, &new);
    doctor_tips(&base, &new);
    let _ = fs::remove_dir_all(&base);
}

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_daemon_serve() {
    let base = temp_state_dir("v2-daemon");
    let repo = v2_repo(&base);
    fs::write(repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let port = pick_free_port().to_string();
    let local = format!("version = 1\n\n[settings]\nbind = \"127.0.0.1\"\nport = {port}\n");
    fs::write(state_dir.join("local.toml"), local).unwrap();
    let new = [("FAKE_VERSION", "0.8.5")];
    serve_refusals(&base, &new);
    discrete_lookup(&base, &new);
    let daemon_calls = base.join("daemon-calls.log");
    // `size` needs the whole budget. Admission requires leftover headroom.
    let mut daemon = start_daemon(&state_dir, &daemon_calls, &[("FAKE_NEED_FROM_MEMORY", "1")]);
    wait_socket(&state_dir).await;
    serve_resolved(&base, &repo, &port, &new);
    let id = check_stored(&state_dir).await;
    check_spawn(&daemon_calls, &state_dir);
    let _daemon = restart_offline(&base, &state_dir, &repo, &daemon_calls, &mut daemon).await;
    replace_kv(&base, &state_dir, &port, &new, id).await;
    stop_demo(&state_dir);
    let _ = fs::remove_dir_all(&base);
}

fn check_lists(base: &std::path::Path, repo: &std::path::Path, new: &[(&str, &str)]) {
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

fn run_variant(base: &std::path::Path, repo: &std::path::Path, new: &[(&str, &str)]) {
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

fn run_refusals(base: &std::path::Path, new: &[(&str, &str)]) {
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

fn check_lookup(base: &std::path::Path, new: &[(&str, &str)]) {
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

fn doctor_class(base: &std::path::Path, new: &[(&str, &str)]) {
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

fn doctor_tips(base: &std::path::Path, new: &[(&str, &str)]) {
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

fn serve_refusals(base: &std::path::Path, new: &[(&str, &str)]) {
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

fn discrete_lookup(base: &std::path::Path, new: &[(&str, &str)]) {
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

async fn wait_socket(state_dir: &std::path::Path) {
    let sock = state_dir.join("control.sock");
    for _ in 0..200 {
        if is_socket_reachable(&sock).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn serve_resolved(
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

fn check_spawn(daemon_calls: &std::path::Path, state_dir: &std::path::Path) {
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

fn start_daemon(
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

async fn check_stored(state_dir: &std::path::Path) -> toml::Value {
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

async fn restart_offline(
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

async fn replace_kv(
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

fn stop_demo(state_dir: &std::path::Path) {
    stop(state_dir, &["stop", "demo"]);
    let out = run_cli(state_dir, &["ps", "--json", "--state-dir"]);
    let ps: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ps["instances"].as_array().unwrap().len(), 0);
    stop(state_dir, &["system", "daemon", "stop"]);
}

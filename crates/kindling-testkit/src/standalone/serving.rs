use super::*;
use serde_json::json;

pub async fn wait_socket(state_dir: &Path, is_socket_reachable: impl AsyncFn(&Path) -> bool) {
    let sock = state_dir.join("control.sock");
    for _ in 0..200 {
        if is_socket_reachable(&sock).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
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

fn discrete_machine_json(dev_gb: f64, free_gb: f64, step: u64) -> String {
    json!({
        "os": "linux", "arch": "x86_64", "device": format!("Fake GPU {step}GB"), "backend": "cuda",
        "device_arch": "sm_120", "shares_host_memory": false, "device_memory_gb": dev_gb,
        "device_free_gb": free_gb, "host_memory_gb": 64.0, "host_available_gb": 60.0,
        "class": format!("cuda-sm_12x-{step}g"), "ram_step": step
    })
    .to_string()
}

pub async fn wait_running_count(state_dir: &Path, count: usize) -> Value {
    for _ in 0..150 {
        let out = run_cli(state_dir, &["ps", "--json", "--state-dir"]);
        if let Ok(ps) = serde_json::from_slice::<Value>(&out.stdout)
            && let Some(arr) = ps["instances"].as_array()
            && arr.len() == count
            && arr.iter().all(|i| i["state"] == "running")
        {
            return ps;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {count} running instance(s)");
}

pub fn stop_cli(state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(kindling_bin())
        .args(args)
        .arg("--state-dir")
        .arg(state_dir)
        .output()
        .unwrap()
}

pub fn run_foreground_v2(base: &Path, repo: &Path) -> Vec<(String, String, String, String)> {
    let dir = repo.join("demo").display().to_string();
    let discrete32 = discrete_machine_json(32.0, 30.0, 32);
    let discrete24_low = discrete_machine_json(24.0, 8.0, 24);
    let mut out = Vec::new();
    for case in foreground_v2_cases(&dir, &discrete32, &discrete24_low) {
        let log = base.join(format!("{}.log", case.label));
        let port = pick_free_port().to_string();
        let child = Command::new(kindling_bin())
            .args(&case.args)
            .args(["--port", &port, "--state-dir"])
            .arg(base.join("state"))
            .env("KINDLING_TESSERAX_BIN", fake_tesserax_bin())
            .env("FAKE_DUMP_ENV", &log)
            .env("KINDLING_RECIPES_REPO", repo)
            .envs(case.env.iter().map(|(k, v)| (*k, v.as_str())))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let _guard = ChildGuard(child);
        let mut started = false;
        for _ in 0..300 {
            if fs::read_to_string(&log).is_ok_and(|t| t.lines().any(|l| l.contains(" serve "))) {
                started = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(started, "{}: serve never started", case.label);
        out.push((
            case.label.to_string(),
            fs::read_to_string(&log).unwrap(),
            case.want_recipe,
            case.want_serve.to_string(),
        ));
    }
    out
}

pub struct DiscreteReport {
    pub asks: [Vec<String>; 3],
    pub stderr_class: [String; 2],
    pub demo_override: Option<bool>,
    pub demo2_budget: u64,
    pub running: usize,
    pub oversized_daemon_err: String,
    pub oversized_fg_err: String,
    pub ple_fg_err: String,
    pub fetched_size_ok: bool,
    pub fetched_serve_asks: Vec<String>,
}

pub async fn run_discrete_daemon(
    base: &Path,
    repo: &Path,
    state_dir: &Path,
    port: &str,
    is_socket_reachable: impl AsyncFn(&Path) -> bool,
) -> DiscreteReport {
    let discrete = discrete_machine_json(32.0, 30.0, 32);
    let env = [
        ("FAKE_VERSION", "0.8.5"),
        ("FAKE_MACHINE", discrete.as_str()),
    ];
    let _daemon = start_daemon(
        state_dir,
        &base.join("discrete-daemon.log"),
        &[
            ("FAKE_MACHINE", discrete.as_str()),
            ("FAKE_NEED_FROM_MEMORY", "1"),
        ],
    );
    wait_socket(state_dir, is_socket_reachable).await;

    // Oversized --budget-gb is rejected consistently in daemon and foreground.
    let (od, _) = run_v2(base, &env, &["serve", "demo", "-d", "--budget-gb", "64"]);
    assert!(!od.status.success());
    let oversized_daemon_err = String::from_utf8_lossy(&od.stderr).into_owned();
    let (ofg, _) = run_v2(base, &env, &["serve", "demo", "--budget-gb", "64"]);
    assert!(!ofg.status.success());
    let oversized_fg_err = String::from_utf8_lossy(&ofg.stderr).into_owned();

    // Foreground preflight rejects discrete PLE exceeding host RAM.
    let ple_env = [
        ("FAKE_VERSION", "0.8.5"),
        ("FAKE_MACHINE", discrete.as_str()),
        ("FAKE_SIZE_PLE", "75161927680"),
    ];
    let (ple_out, ple_calls) = run_v2(base, &ple_env, &["serve", "demo", "--port", port]);
    assert!(!ple_out.status.success());
    assert!(!ple_calls.contains(" serve"), "{ple_calls}");
    let ple_fg_err = String::from_utf8_lossy(&ple_out.stderr).into_owned();

    // Unconstrained first serve keeps class without TESSERA_MEMORY.
    let (o1, c1) = run_v2(base, &env, &["serve", "demo", "-d", "--port", port]);
    assert!(
        o1.status.success(),
        "{}",
        String::from_utf8_lossy(&o1.stderr)
    );
    wait_running_count(state_dir, 1).await;

    // Budgeted serve keeps class via TESSERA_MEMORY and clears numeric_override.
    let s2 = [
        "serve",
        "demo",
        "-d",
        "--port",
        port,
        "--variant",
        "bit300",
        "--budget-gb",
        "18",
    ];
    let (o2, c2) = run_v2(base, &env, &s2);
    assert!(
        o2.status.success(),
        "{}",
        String::from_utf8_lossy(&o2.stderr)
    );
    let stderr1 = String::from_utf8_lossy(&o2.stderr).into_owned();
    wait_running_count(state_dir, 1).await;
    let demo_override = sole_local_instance(state_dir).numeric_override;

    // Second model clamps --budget-gb 20 to remaining 14 GiB.
    let s3 = [
        "serve",
        "demo2",
        "-d",
        "--port",
        port,
        "--slots",
        "2",
        "--budget-gb",
        "20",
    ];
    let (o3, c3) = run_v2(base, &env, &s3);
    assert!(
        o3.status.success(),
        "{}",
        String::from_utf8_lossy(&o3.stderr)
    );
    let stderr2 = String::from_utf8_lossy(&o3.stderr).into_owned();
    let running = wait_running_count(state_dir, 2).await["instances"]
        .as_array()
        .unwrap()
        .len();
    let paths = kindling_local::paths::Paths::with_root(
        state_dir.to_path_buf(),
        kindling_local::paths::InstallMode::User,
    );
    let cfg = kindling_local::local_state::load_local_config(&paths)
        .unwrap()
        .unwrap();
    let demo2_budget = cfg
        .instances
        .iter()
        .find(|i| i.model_name == "demo2")
        .unwrap()
        .budget_bytes;

    // Fetch v2 folder via CLI, then size and serve it.
    assert!(stop_cli(state_dir, &["stop", "--all"]).status.success());
    git_init_repo(repo);
    let fetched = base.join("fetched-demo");
    let fetched_str = fetched.display().to_string();
    let (ft, _) = run_v2(
        base,
        &env,
        &["recipes", "fetch", "demo", "--out", &fetched_str],
    );
    assert!(
        ft.status.success(),
        "{}",
        String::from_utf8_lossy(&ft.stderr)
    );
    let (sz, _) = run_v2(base, &env, &["recipes", "size", &fetched_str, "--json"]);
    let fetched_size_ok = sz.status.success();
    let (fsrv, fcalls) = run_v2(base, &env, &["serve", &fetched_str, "-d", "--port", port]);
    assert!(
        fsrv.status.success(),
        "{}",
        String::from_utf8_lossy(&fsrv.stderr)
    );
    wait_running_count(state_dir, 1).await;
    let fetched_serve_asks = recipe_asks(&fcalls)
        .into_iter()
        .map(str::to_string)
        .collect();

    assert!(stop_cli(state_dir, &["stop", "--all"]).status.success());
    assert!(
        stop_cli(state_dir, &["system", "daemon", "stop"])
            .status
            .success()
    );
    let asks = |c: &str| recipe_asks(c).into_iter().map(str::to_string).collect();
    DiscreteReport {
        asks: [asks(&c1), asks(&c2), asks(&c3)],
        stderr_class: [stderr1, stderr2],
        demo_override,
        demo2_budget,
        running,
        oversized_daemon_err,
        oversized_fg_err,
        ple_fg_err,
        fetched_size_ok,
        fetched_serve_asks,
    }
}

pub fn sole_local_instance(state_dir: &Path) -> kindling_local::local_state::LocalInstance {
    let paths = kindling_local::paths::Paths::with_root(
        state_dir.to_path_buf(),
        kindling_local::paths::InstallMode::User,
    );
    let mut cfg = kindling_local::local_state::load_local_config(&paths)
        .unwrap()
        .unwrap();
    assert_eq!(cfg.instances.len(), 1);
    cfg.instances.remove(0)
}

fn git_init_repo(repo: &Path) {
    for args in [
        &["init", "-q"][..],
        &["add", "-A"][..],
        &["commit", "-qm", "no index yet"][..],
    ] {
        let mut git = Command::new("git");
        git.args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args);
        assert!(git.current_dir(repo).status().unwrap().success());
    }
}

pub fn recipe_asks(calls: &str) -> Vec<&str> {
    calls.lines().filter(|l| l.contains(" recipe")).collect()
}

struct ForegroundCase {
    label: &'static str,
    env: Vec<(&'static str, String)>,
    args: Vec<&'static str>,
    want_recipe: String,
    want_serve: &'static str,
}

fn foreground_v2_cases(dir: &str, discrete32: &str, discrete24_low: &str) -> Vec<ForegroundCase> {
    vec![
        ForegroundCase {
            label: "unified-fg",
            env: vec![("FAKE_VERSION", "0.8.5".into())],
            args: vec![
                "serve",
                "demo",
                "--variant",
                "bit300",
                "--slots",
                "2",
                "--max-model-len",
                "16384",
                "--kv-cache-tokens",
                "32768",
            ],
            want_recipe: format!("--recipe {dir} --variant bit300 --slots 2 recipe --json"),
            want_serve: "--max-model-len 16384 --slots 2 --kv-cache-tokens 32768",
        },
        ForegroundCase {
            label: "discrete-fg",
            env: vec![
                ("FAKE_VERSION", "0.8.5".into()),
                ("FAKE_MACHINE", discrete32.into()),
            ],
            args: vec!["serve", "demo", "--variant", "bit300", "--budget-gb", "12"],
            want_recipe: format!(
                "--recipe {dir} --variant bit300 recipe --json TESSERA_MEMORY={}",
                12u64 << 30
            ),
            want_serve: "--max-model-len 32768 --slots 4 --kv-cache-tokens 65536",
        },
        ForegroundCase {
            label: "discrete-lowfree-fg",
            env: vec![
                ("FAKE_VERSION", "0.8.5".into()),
                ("FAKE_MACHINE", discrete24_low.into()),
            ],
            args: vec!["serve", "demo", "--variant", "bit300", "--budget-gb", "16"],
            want_recipe: format!(
                "--recipe {dir} --variant bit300 recipe --json TESSERA_MEMORY={}",
                8u64 << 30
            ),
            want_serve: "--max-model-len 32768 --slots 4 --kv-cache-tokens 65536",
        },
    ]
}

pub fn run_parity_checks(base: &Path, new: &[(&str, &str)]) {
    // Non-chat embed recipe rejects chat prompts before spawning serve.
    let embed = base.join("embed.toml");
    fs::write(
        &embed,
        "name = \"emb\"\n[weights]\nhf = \"kindlingai/emb@0123456789abcdef0123456789abcdef01234567\"\n[serve]\ntask = \"embed\"\n",
    )
    .unwrap();
    let (out, calls) = run_v2(base, new, &["run", embed.to_str().unwrap(), "hello"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && err.contains("embed"), "{err}");
    assert!(!calls.contains(" serve"), "{calls}");

    // Dual dir prefers recipe.toml. V2-only dir shows model.json.
    let dual = base.join("dual-show");
    fs::create_dir_all(&dual).unwrap();
    let hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
    let valid_v2 = json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "dual"},
        "base": {"weights": {"hf": hf}, "serve": {"task": "generate"}},
        "variants": [{"name": "bit300", "status": "stable"}]
    });
    fs::write(dual.join("model.json"), valid_v2.to_string()).unwrap();
    fs::write(
        dual.join("recipe.toml"),
        format!("name = \"legacy\"\n[weights]\nhf = \"{hf}\"\n[serve]\ntask = \"generate\"\n"),
    )
    .unwrap();
    let (show, _) = run_v2(base, new, &["recipes", "show", dual.to_str().unwrap()]);
    let show_out = String::from_utf8_lossy(&show.stdout);
    assert!(
        show.status.success() && show_out.contains("name = \"legacy\""),
        "{show_out}"
    );
    let v2_only = base.join("v2-only-show");
    fs::create_dir_all(&v2_only).unwrap();
    fs::write(v2_only.join("model.json"), valid_v2.to_string()).unwrap();
    let (show_v2, _) = run_v2(base, new, &["recipes", "show", v2_only.to_str().unwrap()]);
    let show_v2_out = String::from_utf8_lossy(&show_v2.stdout);
    assert!(
        show_v2.status.success() && show_v2_out.contains("\"schema\""),
        "{show_v2_out}"
    );

    // `recipes check` validates v2 model folders.
    let chk = Command::new(kindling_bin())
        .args(["recipes", "check", v2_only.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        chk.status.success(),
        "{}",
        String::from_utf8_lossy(&chk.stderr)
    );

    // `recipes size` validates flattened recipe before invoking `tesserax size`.
    let evil_env = [new[0], ("FAKE_RECIPE_EVIL", "1")];
    let (evil_sz, evil_calls) = run_v2(base, &evil_env, &["recipes", "size", "demo", "--json"]);
    assert!(!evil_sz.status.success());
    assert!(!evil_calls.contains(" size"), "{evil_calls}");

    // `--no-p2p` rejects P2P-only v2 recipes before `tesserax size` measurement.
    let p2p_env = [new[0], ("FAKE_RECIPE_P2P_ONLY", "1")];
    let (p2p_out, p2p_calls) = run_v2(base, &p2p_env, &["serve", "demo", "-d", "--no-p2p"]);
    assert!(!p2p_out.status.success());
    assert!(!p2p_calls.contains(" size"), "{p2p_calls}");

    // `--no-p2p` threads TESSERA_NO_P2P=1 to every probe (recipe, size, serve).
    let (np_out, np_calls) = run_v2(base, new, &["run", "demo", "hi", "--no-p2p"]);
    assert!(
        np_out.status.success(),
        "{}",
        String::from_utf8_lossy(&np_out.stderr)
    );
    for sub in [" recipe --json", " size", " serve "] {
        let line = np_calls
            .lines()
            .find(|l| l.contains(sub))
            .unwrap_or_else(|| panic!("missing {sub} in {np_calls}"));
        assert!(line.contains("TESSERA_NO_P2P=1"), "{line}");
    }
    let np_state = base.join("nop2p-daemon-state");
    let np_log = base.join("nop2p-daemon.log");
    let np_port = pick_free_port().to_string();
    let np_d = Command::new(kindling_bin())
        .args(["serve", "demo", "-d", "--no-p2p", "--port", &np_port])
        .args(["--state-dir"])
        .arg(&np_state)
        .env("KINDLING_TESSERAX_BIN", fake_tesserax_bin())
        .env("FAKE_DUMP_ENV", &np_log)
        .env("KINDLING_RECIPES_REPO", base.join("repo"))
        .env("FAKE_VERSION", "0.8.5")
        .output()
        .unwrap();
    assert!(
        np_d.status.success(),
        "{}",
        String::from_utf8_lossy(&np_d.stderr)
    );
    request_daemon_stop(&np_state);
    let np_d_calls = fs::read_to_string(&np_log).unwrap_or_default();
    for sub in [" recipe --json", " size"] {
        let line = np_d_calls
            .lines()
            .find(|l| l.contains(sub))
            .unwrap_or_else(|| panic!("missing {sub} in {np_d_calls}"));
        assert!(line.contains("TESSERA_NO_P2P=1"), "{line}");
    }

    // Zero need with failed measurement never persists zero budget.
    let zero_state = base.join("zero-state");
    let zero_out = Command::new(kindling_bin())
        .args(["serve", "demo", "-d", "--state-dir"])
        .arg(&zero_state)
        .env("KINDLING_TESSERAX_BIN", fake_tesserax_bin())
        .env("KINDLING_RECIPES_REPO", base.join("repo"))
        .env("FAKE_VERSION", "0.8.5")
        .env("FAKE_RECIPE_ZERO_NEED", "1")
        .env("FAKE_SIZE_FAIL", "1")
        .output()
        .unwrap();
    assert!(!zero_out.status.success());
    assert!(!zero_state.join("local.toml").exists());

    // Zero available room rejects --budget-gb before persisting config.
    let no_room_state = base.join("noroom-state");
    let no_room_out = Command::new(kindling_bin())
        .args(["serve", "demo", "-d", "--budget-gb", "8", "--state-dir"])
        .arg(&no_room_state)
        .env("KINDLING_TESSERAX_BIN", fake_tesserax_bin())
        .env("KINDLING_RECIPES_REPO", base.join("repo"))
        .env("FAKE_VERSION", "0.8.5")
        .env("FAKE_DEVICE_FREE_GB", "0")
        .env("FAKE_HOST_AVAILABLE_GB", "0")
        .output()
        .unwrap();
    assert!(!no_room_out.status.success());
    assert!(!no_room_state.join("local.toml").exists());

    // `models pull --variant` passes --variant to v2 recipe resolution.
    let (pull, pull_calls) = run_v2(
        base,
        new,
        &["models", "pull", "demo", "--variant", "bit300"],
    );
    assert!(
        pull.status.success(),
        "{}",
        String::from_utf8_lossy(&pull.stderr)
    );
    assert!(pull_calls.contains("--variant bit300"), "{pull_calls}");

    // Offline v2 resolution succeeds from cached index.v2.json.
    let cache_dir = base.join("state/cache/recipes");
    fs::create_dir_all(&cache_dir).unwrap();
    let key = {
        use sha2::{Digest, Sha256};
        let d = Sha256::digest(b"gh:kindlingai/recipes@main");
        d.iter()
            .take(8)
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    fs::write(
        cache_dir.join(format!("{key}-index.v2.json")),
        MOCK_INDEX_V2,
    )
    .unwrap();
    let off = Command::new(kindling_bin())
        .args(["recipes", "size", "demo", "--json", "--state-dir"])
        .arg(base.join("state"))
        .env("KINDLING_TESSERAX_BIN", fake_tesserax_bin())
        .env("KINDLING_OFFLINE", "1")
        .env("FAKE_VERSION", "0.8.5")
        .output()
        .unwrap();
    assert!(
        off.status.success(),
        "{}",
        String::from_utf8_lossy(&off.stderr)
    );

    // Offline `recipes fetch` materializes cached model.json and overlays.json.
    let ov_v2 = json!({
        "schema": "2.0.0",
        "overlays": {
            "demo": {
                "schema": "2.0.0", "kind": "overlays",
                "overlays": {"cuda": {"serve": {"reads": "direct"}}}
            }
        }
    });
    fs::write(
        cache_dir.join(format!("{key}-overlays.v2.json")),
        ov_v2.to_string(),
    )
    .unwrap();
    let off_dir = base.join("offline-fetched");
    let off_fetch = Command::new(kindling_bin())
        .args(["recipes", "fetch", "demo", "--out"])
        .arg(&off_dir)
        .args(["--state-dir"])
        .arg(base.join("state"))
        .env("KINDLING_OFFLINE", "1")
        .output()
        .unwrap();
    assert!(
        off_fetch.status.success(),
        "{}",
        String::from_utf8_lossy(&off_fetch.stderr)
    );
    assert!(off_dir.join("model.json").is_file());
    assert!(off_dir.join("overlays.json").is_file());

    // `bench` enforces preflight_fit before serving v2 recipes.
    let big = [new[0], ("FAKE_NEED", "214748364800")];
    let (bout, bcalls) = run_v2(
        base,
        &big,
        &["bench", "demo", "--variant", "bit300", "--probe-only"],
    );
    assert!(!bout.status.success());
    assert!(!bcalls.contains(" serve"), "{bcalls}");

    // `bench` preserves chosen variant in report JSON.
    let mock_rm = crate::bench::write_mock_realmark(base);
    let (bok, _) = run_v2(
        base,
        new,
        &[
            "bench",
            "demo",
            "--variant",
            "bit300",
            "--probe-only",
            "--json",
            "--realmark",
            mock_rm.to_str().unwrap(),
        ],
    );
    assert!(
        bok.status.success(),
        "{}",
        String::from_utf8_lossy(&bok.stderr)
    );
    let report: Value = serde_json::from_slice(&bok.stdout).unwrap();
    assert_eq!(report["target"]["variant"], "bit300");
}

pub fn v2_ids(out: &std::process::Output) -> Vec<String> {
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    rows.iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

pub fn check_lists(base: &Path, repo: &Path, new: &[(&str, &str)]) {
    git_init_repo(repo);
    let (out, _) = run_v2(base, new, &["recipes", "list", "--json"]);
    assert!(!out.status.success());
    fs::write(repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    let (out, _) = run_v2(base, new, &["recipes", "list", "--json"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v2_ids(&out), ["demo", "demo2"]);
    assert_eq!(
        (&rows[0]["id"], &rows[0]["schema"]),
        (&json!("demo"), &json!(2))
    );
    let (out, _) = run_v2(
        base,
        new,
        &["recipes", "list", "--json", "--model", "demo2"],
    );
    assert_eq!(v2_ids(&out), ["demo2"]);
}

pub fn run_variant(base: &Path, repo: &Path, new: &[(&str, &str)]) {
    let dir = repo.join("demo").display().to_string();
    let (out, calls) = run_v2(
        base,
        new,
        &["run", "demo", "hi", "--variant", "bit300", "--slots", "2"],
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("demo: class cuda-sm_12x-128g, variant bit300, KV fp8"),
        "{err}"
    );
    assert!(
        calls.contains(&format!(
            "--recipe {dir} --variant bit300 --slots 2 recipe --json"
        )),
        "{calls}"
    );
    assert!(calls.lines().any(|l| l.contains(" size ")), "{calls}");
    let serve = calls.lines().find(|l| l.contains(" serve ")).unwrap();
    assert!(
        serve.contains(" serve ") && serve.contains("--slots 2"),
        "{serve}"
    );
}

pub fn run_refusals(base: &Path, new: &[(&str, &str)]) {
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

pub fn check_lookup(base: &Path, new: &[(&str, &str)]) {
    let (out, calls) = run_v2(base, &[("FAKE_VERSION", "0.8.4")], &["run", "demo", "hi"]);
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr).contains("requires tesserax >=0.8.5")
    );
    assert!(!calls.contains("recipe --json"));
    let pinned = "kindlingai/demo-model@0123456789abcdef0123456789abcdef01234567";
    let (out, calls) = run_v2(base, new, &["run", pinned, "hi"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!calls.contains("--version"), "{calls}");
}

pub fn doctor_class(base: &Path, new: &[(&str, &str)]) {
    let (out, _) = run_v2(base, new, &["doctor", "--model", "demo"]);
    let text = String::from_utf8_lossy(&out.stdout);
    for needle in [
        "Class: cuda-sm_12x-128g (RAM step 128 GiB)",
        "Model demo: variant bit400 (default), KV fp8",
        "  layer official:cuda/sm_12* (measured)",
    ] {
        assert!(text.contains(needle), "{text}");
    }
    let (out, _) = run_v2(base, new, &["doctor", "--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        (report["class"].as_str(), report["ram_step"].as_u64()),
        (Some("cuda-sm_12x-128g"), Some(128))
    );
    assert!(report.get("model").is_none());
}

pub fn doctor_tips(base: &Path, new: &[(&str, &str)]) {
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[new[0], ("FAKE_RECIPE_FAIL", "1")], "could not resolve"),
        (
            &[new[0], ("FAKE_RECIPE_FITS", "0")],
            "could not select a variant",
        ),
        (
            &[new[0], ("FAKE_RECIPE_NO_RECIPE", "1")],
            "returned an empty recipe",
        ),
        (
            &[
                new[0],
                ("KINDLING_DOCTOR_MODEL_TIMEOUT_MS", "200"),
                ("FAKE_RECIPE_DELAY_MS", "1500"),
            ],
            "timed out resolving `demo`",
        ),
    ];
    for (env, tip) in cases {
        let (out, _) = run_v2(base, env, &["doctor", "--model", "demo"]);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(!out.status.success() && text.contains(tip), "{text}");
    }
}

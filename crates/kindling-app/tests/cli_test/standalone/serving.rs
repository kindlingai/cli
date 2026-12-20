use super::*;
pub(crate) use kindling_testkit::standalone::serving::*;

async fn wait_running(state_dir: &Path) -> Value {
    wait_running_count(state_dir, 1).await
}

pub fn check_lists(base: &Path, repo: &Path, new: &[(&str, &str)]) {
    git_init_repo(repo);
    // No index.v2.json yet: fails without v1 fallback.
    let (out, _) = run_v2(base, new, &["recipes", "list", "--json"]);
    assert!(!out.status.success());

    fs::write(repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    let (out, _) = run_v2(base, new, &["recipes", "list", "--json"]);
    crate::assert_success(&out, "recipes list");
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
    let serve = calls.lines().find(|l| l.contains(" serve ")).unwrap();
    assert!(
        serve.starts_with(&format!("--recipe {dir} --variant bit300 serve"))
            && serve.contains("--slots 2"),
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
    crate::assert_success(&out, "run pinned model");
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

pub fn serve_refusals(base: &Path, new: &[(&str, &str)]) {
    let (out, calls) = run_v2(base, &[("FAKE_VERSION", "0.8.4")], &["serve", "demo", "-d"]);
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr).contains("requires tesserax >=0.8.5")
    );
    assert!(!calls.contains(" recipe"), "{calls}");
    let (out, _) = run_v2(base, new, &["serve", "demo", "-d", "--profile", "x"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("with --variant, not --profile"));
    let no_fit = [new[0], ("FAKE_RECIPE_FITS", "0")];
    let (out, _) = run_v2(base, &no_fit, &["serve", "demo", "-d"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("could not select a variant on cuda-sm_12x-128g"),
        "{err}"
    );
    assert!(err.contains("upgrade tesserax (have 0.8.5, min_tesserax >=9.0.0)"));
    let (_, calls) = run_v2(base, &no_fit, &["serve", "demo", "-d", "--budget-gb", "8"]);
    assert!(
        calls.contains(&format!(" recipe --json TESSERA_MEMORY={}\n", 8u64 << 30)),
        "{calls}"
    );
}

pub fn serve_resolved(base: &Path, repo: &Path, port: &str, new: &[(&str, &str)]) {
    let args = [
        "serve",
        "demo",
        "-d",
        "--port",
        port,
        "--variant",
        "bit300",
        "--slots",
        "2",
    ];
    let (out, calls) = run_v2(base, new, &args);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("demo: class cuda-sm_12x-128g, variant bit300, KV fp8"),
        "{err}"
    );
    let dir = repo.join("demo").display().to_string();
    assert_eq!(
        recipe_asks(&calls),
        [format!(
            "--recipe {dir} --variant bit300 --slots 2 recipe --json TESSERA_MEMORY={}",
            98u64 << 30
        )]
    );
    assert!(!calls.contains(" serve"), "{calls}");
}

pub fn check_spawn(daemon_calls: &Path, state_dir: &Path) {
    let spawned = fs::read_to_string(daemon_calls).unwrap();
    let serve_line = spawned.lines().find(|l| l.contains(" serve ")).unwrap();
    for knob in [
        "--max-model-len 32768",
        "--slots 2",
        "--kv-cache-tokens 65536",
    ] {
        assert!(serve_line.contains(knob), "{serve_line}");
    }
    crate::assert_success(
        &run_cli(state_dir, &["logs", "demo", "-n", "5", "--state-dir"]),
        "logs",
    );
}

pub async fn check_stored(state_dir: &Path) -> String {
    let ps = wait_running(state_dir).await;
    assert_eq!(ps["instances"][0]["model_name"], "demo");
    let inst = sole_local_instance(state_dir);
    assert_eq!(inst.budget_bytes, 98 << 30);
    assert!(inst.profile.is_none());
    let recipe: toml::Table = inst.recipe_toml.parse().unwrap();
    let serve = recipe["serve"].as_table().unwrap();
    for (key, want) in [
        ("kv_dtype", toml::Value::from("fp8")),
        ("slots", toml::Value::from(4)),
        ("kv_cache_tokens", toml::Value::from(65536)),
        ("mtp", toml::Value::from(3)),
        ("manifest", toml::Value::from("bit300")),
    ] {
        assert_eq!(serve[key], want, "{recipe}");
    }
    assert_eq!(
        recipe["config"]["generation_config.json"]["top_p"].as_float(),
        Some(0.95)
    );
    assert!(!recipe.contains_key("about"), "nulls are dropped: {recipe}");
    inst.id
}

pub async fn restart_offline(
    base: &Path,
    state_dir: &Path,
    repo: &Path,
    daemon_calls: &Path,
    daemon: &mut ChildGuard,
) -> ChildGuard {
    crate::assert_success(&stop_cli(state_dir, &["system", "daemon", "stop"]), "stop");
    daemon.0.wait().unwrap();
    let offline = base.join("repo-offline");
    fs::rename(repo, &offline).unwrap();
    let _daemon = start_daemon(state_dir, daemon_calls, &[("FAKE_RECIPE_FAIL", "1")]);
    assert_eq!(
        wait_running(state_dir).await["instances"][0]["model_name"],
        "demo"
    );
    fs::rename(&offline, repo).unwrap();
    _daemon
}

pub async fn replace_kv(
    base: &Path,
    state_dir: &Path,
    port: &str,
    new: &[(&str, &str)],
    id: String,
) {
    let args = [
        "serve",
        "demo",
        "-d",
        "--port",
        port,
        "--kv-cache-tokens",
        "1000",
    ];
    let (out, _) = run_v2(base, new, &args);
    crate::assert_success(&out, "replace kv");
    let inst = sole_local_instance(state_dir);
    assert_eq!(inst.id, id);
    assert_eq!(inst.budget_bytes, 0);
    assert_eq!(inst.knobs.kv_cache_tokens, Some(1000));
    wait_running(state_dir).await;
}

pub fn stop_demo(state_dir: &Path) {
    crate::assert_success(&stop_cli(state_dir, &["stop", "demo"]), "stop demo");
    let out = run_cli(state_dir, &["ps", "--json", "--state-dir"]);
    let ps: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ps["instances"].as_array().unwrap().len(), 0);
    crate::assert_success(&stop_cli(state_dir, &["system", "daemon", "stop"]), "stop");
}

/// Multi-instance v2 daemon serve on a discrete 32 GiB GPU.
pub async fn check_discrete_daemon(base: &Path, repo: &Path, state_dir: &Path, port: &str) {
    let r = run_discrete_daemon(base, repo, state_dir, port, is_socket_reachable).await;
    let d1 = repo.join("demo").display().to_string();
    let d2 = repo.join("demo2").display().to_string();
    assert_eq!(r.asks[0], [format!("--recipe {d1} recipe --json")]);
    assert_eq!(
        r.asks[1],
        [format!(
            "--recipe {d1} --variant bit300 recipe --json TESSERA_MEMORY={}",
            18u64 << 30
        )]
    );
    assert_eq!(
        r.asks[2],
        [format!(
            "--recipe {d2} --slots 2 recipe --json TESSERA_MEMORY={}",
            14u64 << 30
        )]
    );
    for msg in &r.stderr_class {
        assert!(msg.contains("class cuda-sm_12x-32g"), "{msg}");
    }
    assert_eq!(
        (r.demo_override, r.demo2_budget, r.running),
        (Some(false), 14 << 30, 2)
    );
    assert!(r.oversized_daemon_err.contains("exceeds device memory"));
    assert!(r.oversized_fg_err.contains("exceeds device memory"));
    assert!(r.ple_fg_err.contains("host RAM"));
    let fetched = fs::canonicalize(base.join("fetched-demo")).unwrap();
    assert!(r.fetched_size_ok);
    assert_eq!(
        r.fetched_serve_asks,
        [format!("--recipe {} recipe --json", fetched.display())]
    );
}

/// Foreground v2 serve on unified-memory and discrete-GPU machines.
pub fn check_foreground_v2(base: &Path, repo: &Path) {
    for (label, calls, want_recipe, want_serve) in run_foreground_v2(base, repo) {
        assert!(calls.lines().any(|l| l == want_recipe), "{label}: {calls}");
        assert!(
            calls
                .lines()
                .any(|l| l.contains(" serve ") && l.contains(&want_serve)),
            "{label}: {calls}"
        );
    }
}

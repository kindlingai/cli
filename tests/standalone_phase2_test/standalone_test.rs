use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_serve_lifecycle() {
    let base = temp_state_dir("daemon");
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let proxy_port = pick_free_port();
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

    // Serve a local recipe detached via `kindling serve -d`.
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

    // `status --json` shows the running instance's model_name.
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

    // With <state>/token (linked), `serve -d` must refuse cleanly.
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

    // `hf-token` works via control.sock when linked, silent when piped.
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

    // `status --json` works with the daemon stopped.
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
async fn bare_run_compatible() {
    let base = temp_state_dir("run-compat");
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
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while !is_socket_reachable(&sock).await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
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

#[test]
fn one_shot_run() {
    let base = temp_state_dir("run-oneshot");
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
    let base = temp_state_dir("detach-profile");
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

    // The daemon must pass the profile to every verb.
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

#[test]
fn detached_live_realtime() {
    let base = temp_state_dir("detach-live");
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

    // Old installed engines are refused despite a newer compiled pin.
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
fn foreground_checks_fit() {
    let base = temp_state_dir("preflight");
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
    let base = temp_state_dir("portal-reject");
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

#[test]
fn v2_run_resolves() {
    let base = temp_state_dir("v2-run");
    let repo = v2_repo(&base);
    let new = [("FAKE_VERSION", "v0.8.5")];
    let git = |args: &[&str]| {
        let mut git = Command::new("git");
        git.args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args);
        assert!(git.current_dir(&repo).status().unwrap().success());
    };
    git(&["init", "-q"]);
    git(&["add", "-A"]);
    git(&["commit", "-qm", "v1 only"]);

    // No index.v2.json yet: v1 rows list, no error.
    let (out, _) = run_v2(&base, &new, &["recipes", "list", "--json"]);
    assert_eq!(v2_ids(&out), ["demo-rtx-5090", "demo-mac-m4"]);
    fs::write(repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    let (out, _) = run_v2(&base, &new, &["recipes", "list", "--json"]);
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
        &base,
        &new,
        &["recipes", "list", "--json", "--backend", "cuda"],
    );
    assert_eq!(v2_ids(&out), ["demo-rtx-5090"]);
    let (out, _) = run_v2(&base, &new, &["recipes", "list", "--json", "--ref", "HEAD"]);
    assert_eq!(v2_ids(&out), ["demo-rtx-5090", "demo-mac-m4"]);

    let dir = repo.join("demo").display().to_string();
    let run = ["run", "demo", "hi", "--variant", "bit300", "--slots", "2"];
    let (out, calls) = run_v2(&base, &new, &run);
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

    let no_fit = [("FAKE_VERSION", "0.8.5"), ("FAKE_RECIPE_FITS", "0")];
    let (out, calls) = run_v2(&base, &no_fit, &["run", "demo", "hi"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("could not select a variant on cuda-sm_12x-128g"),
        "{err}"
    );
    assert!(err.contains("upgrade tesserax (have 0.8.5, min_tesserax >=9.0.0)"));
    assert!(!out.status.success() && !calls.contains(" serve"));

    let (out, _) = run_v2(&base, &new, &["run", "demo", "hi", "--profile", "x"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("with --variant, not --profile"));

    // Older engine: today's v1 lookup, which lacks a `demo` id.
    let old = [("FAKE_VERSION", "0.8.4")];
    let (out, calls) = run_v2(&base, &old, &["run", "demo", "hi"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("no recipe `demo`"));
    assert!(!calls.contains("recipe --json"));

    // A pinned Hugging Face ref skips the version probe.
    let pinned = "kindlingai/demo-model@0123456789abcdef0123456789abcdef01234567";
    let (out, calls) = run_v2(&base, &new, &["run", pinned, "hi"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!calls.contains("--version"), "{calls}");

    let (out, _) = run_v2(&base, &new, &["doctor", "--model", "demo"]);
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
    let (out, _) = run_v2(&base, &new, &["doctor", "--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    let class = (report["class"].as_str(), report["ram_step"].as_u64());
    assert_eq!(class, (Some("cuda-sm_12x-128g"), Some(128)));
    assert!(report.get("model").is_none());
    // A failing or hung engine leaves a tip.
    for (env, tip) in [
        (("FAKE_RECIPE_FAIL", "1"), "could not resolve"),
        (
            ("FAKE_RECIPE_DELAY_MS", "8000"),
            "timed out resolving `demo`",
        ),
    ] {
        let (out, _) = run_v2(&base, &[new[0], env], &["doctor", "--model", "demo"]);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && text.contains(tip), "{text}");
    }
    let _ = fs::remove_dir_all(&base);
}

/// Polls `ps --json` until one instance runs.
async fn wait_running(state_dir: &std::path::Path) -> Value {
    for _ in 0..150 {
        let out = Command::new(kindling_bin())
            .args(["ps", "--json", "--state-dir"])
            .arg(state_dir)
            .output()
            .unwrap();
        if let Ok(ps) = serde_json::from_slice::<Value>(&out.stdout)
            && ps["instances"][0]["state"] == "running"
        {
            return ps;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no instance reached running");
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

    // Refusals happen before any daemon is involved.
    let (out, calls) = run_v2(
        &base,
        &[("FAKE_VERSION", "0.8.4")],
        &["serve", "demo", "-d"],
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("no recipe `demo`"));
    assert!(!calls.contains(" recipe"), "{calls}");
    let (out, _) = run_v2(&base, &new, &["serve", "demo", "-d", "--profile", "x"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("which has no profiles: drop --profile"));
    let no_fit = [new[0], ("FAKE_RECIPE_FITS", "0")];
    let (out, _) = run_v2(&base, &no_fit, &["serve", "demo", "-d"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("could not select a variant on cuda-sm_12x-128g"),
        "{err}"
    );
    assert!(err.contains("upgrade tesserax (have 0.8.5, min_tesserax >=9.0.0)"));
    // `--budget-gb` caps the room the engine picks in.
    let budget = ["serve", "demo", "-d", "--budget-gb", "8"];
    let (_, calls) = run_v2(&base, &no_fit, &budget);
    assert!(calls.contains(" recipe --json --vram-gib 8\n"), "{calls}");
    // A discrete GPU keeps today's v1 lookup.
    let discrete = json!({
        "os": "linux", "arch": "x86_64", "device": "Fake GPU 32GB", "backend": "cuda",
        "device_arch": "sm_120", "shares_host_memory": false, "device_memory_gb": 32.0,
        "device_free_gb": 30.0, "host_memory_gb": 64.0, "host_available_gb": 60.0,
        "class": "cuda-sm_12x-32g", "ram_step": 32
    })
    .to_string();
    let env = [new[0], ("FAKE_MACHINE", discrete.as_str())];
    let (out, calls) = run_v2(&base, &env, &["serve", "demo", "-d"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("no recipe `demo`"));
    assert!(!calls.contains(" recipe"), "{calls}");

    let daemon_calls = base.join("daemon-calls.log");
    let start_daemon = |env: &[(&str, &str)]| {
        let child = Command::new(kindling_bin())
            .args(["system", "daemon", "run", "--state-dir"])
            .arg(&state_dir)
            .arg("--tesserax")
            .arg(fake_tesserax_bin())
            .env("KINDLING_PORTAL_URL", "http://127.0.0.1:1")
            .env("FAKE_DUMP_ENV", &daemon_calls)
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        ChildGuard(child)
    };
    // `size` needs the whole budget. Admission requires leftover headroom.
    let mut daemon = start_daemon(&[("FAKE_NEED_FROM_MEMORY", "1")]);
    let sock = state_dir.join("control.sock");
    for _ in 0..200 {
        if is_socket_reachable(&sock).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let serve = ["serve", "demo", "-d", "--port", &port, "--slots", "2"];
    let (out, calls) = run_v2(&base, &new, &serve);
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

    let ps = wait_running(&state_dir).await;
    assert_eq!(ps["instances"][0]["model_name"], "demo");
    // Store the engine's chosen recipe, knobs and need.
    let stored = |key: &str| -> toml::Value {
        let raw = fs::read_to_string(state_dir.join("local.toml")).unwrap();
        let cfg: toml::Table = raw.parse().unwrap();
        let instances = cfg["instances"].as_array().unwrap();
        assert_eq!(instances.len(), 1, "{raw}");
        instances[0]
            .get(key)
            .cloned()
            .unwrap_or(toml::Value::from(""))
    };
    assert_eq!(stored("budget_bytes").as_integer(), Some(98 << 30));
    assert_eq!(stored("profile").as_str(), Some(""));
    let recipe: toml::Table = stored("recipe_toml").as_str().unwrap().parse().unwrap();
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
    let id = stored("id");
    let spawned = fs::read_to_string(&daemon_calls).unwrap();
    let serve_line = spawned.lines().find(|l| l.contains(" serve ")).unwrap();
    for knob in [
        "--max-model-len 32768",
        "--slots 2",
        "--kv-cache-tokens 65536",
    ] {
        assert!(serve_line.contains(knob), "{serve_line}");
    }

    let logs = Command::new(kindling_bin())
        .args(["logs", "demo", "-n", "5", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        logs.status.success(),
        "{}",
        String::from_utf8_lossy(&logs.stderr)
    );

    // Restart restores the instance without the repo or another resolution.
    let stop = |args: &[&str]| {
        let out = Command::new(kindling_bin())
            .args(args)
            .arg("--state-dir")
            .arg(&state_dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    stop(&["system", "daemon", "stop"]);
    daemon.0.wait().unwrap();
    let offline = base.join("repo-offline");
    fs::rename(&repo, &offline).unwrap();
    let _daemon = start_daemon(&[("FAKE_RECIPE_FAIL", "1")]);
    let ps = wait_running(&state_dir).await;
    assert_eq!(ps["instances"][0]["model_name"], "demo");
    fs::rename(&offline, &repo).unwrap();

    // Relaunching with less KV replaces it. `size` sets the budget.
    let again = [
        "serve",
        "demo",
        "-d",
        "--port",
        &port,
        "--kv-cache-tokens",
        "1000",
    ];
    let (out, _) = run_v2(&base, &new, &again);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stored("id"), id);
    assert_eq!(stored("budget_bytes").as_integer(), Some(0));
    assert_eq!(stored("knobs")["kv_cache_tokens"].as_integer(), Some(1000));
    wait_running(&state_dir).await;

    stop(&["stop", "demo"]);
    let out = Command::new(kindling_bin())
        .args(["ps", "--json", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    let ps: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ps["instances"].as_array().unwrap().len(), 0);
    stop(&["system", "daemon", "stop"]);
    let _ = fs::remove_dir_all(&base);
}

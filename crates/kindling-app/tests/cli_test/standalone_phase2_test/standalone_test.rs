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
    crate::assert_success(&out, "kindling run <model> <prompt>");
    let _ = fs::remove_dir_all(&base);
}

#[cfg(target_os = "linux")]
#[test]
fn logs_suggest_foreground() {
    let dir = temp_state_dir("no-journal");
    let out = Command::new(env!("CARGO_BIN_EXE_kindling"))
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
    let out = Command::new(env!("CARGO_BIN_EXE_kindling"))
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
    run_parity_checks(&base, &new);
    let _ = fs::remove_dir_all(&base);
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
    let daemon_calls = base.join("daemon-calls.log");
    // `size` needs the whole budget. Admission requires leftover headroom.
    let mut daemon = start_daemon(&state_dir, &daemon_calls, &[("FAKE_NEED_FROM_MEMORY", "1")]);
    wait_socket(&state_dir, is_socket_reachable).await;
    serve_resolved(&base, &repo, &port, &new);
    let id = check_stored(&state_dir).await;
    check_spawn(&daemon_calls, &state_dir);
    let _daemon = restart_offline(&base, &state_dir, &repo, &daemon_calls, &mut daemon).await;
    replace_kv(&base, &state_dir, &port, &new, id).await;
    stop_demo(&state_dir);
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_discrete_and_foreground() {
    let base = temp_state_dir("v2-discrete");
    let repo = v2_repo(&base);
    fs::write(repo.join("index.v2.json"), MOCK_INDEX_V2).unwrap();
    let state_dir = base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let port = pick_free_port().to_string();
    let local = format!("version = 1\n\n[settings]\nbind = \"127.0.0.1\"\nport = {port}\n");
    fs::write(state_dir.join("local.toml"), local).unwrap();
    check_discrete_daemon(&base, &repo, &state_dir, &port).await;
    check_foreground_v2(&base, &repo);
    let _ = fs::remove_dir_all(&base);
}

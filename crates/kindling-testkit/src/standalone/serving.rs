use super::*;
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

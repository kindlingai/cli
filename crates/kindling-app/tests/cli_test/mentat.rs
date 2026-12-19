use kindling::components::ManagerDeps;

use kindling::loader::{LoaderManager, LoaderP2pOptions, build_loader_serve_args};
use kindling::mentat::{MentatManager, MentatState, validate_mentat_network};
use kindling::paths::Paths;
use kindling::proto::{
    DesiredInstance, DesiredMentat, DesiredModelLoader, DesiredState, LoaderState, MentatStatus,
};

use kindling_testkit::find_test_binary;
use kindling_testkit::kindling_bin;
pub(crate) use kindling_testkit::mentat::*;
use kindling_testkit::pick_free_port;
use serde_json::Value;
use std::fs;
use std::net::SocketAddrV4;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;

pub fn test_manager(paths: &Paths) -> (Arc<MentatManager>, DesiredMentat) {
    let fake_mentatd = find_test_binary("fake_mentatd");
    let resolver = Arc::new(StaticComponentResolver { bin: fake_mentatd });
    let ifaces = mock_lan_ifaces();

    // Verify pure validation rejects 0.0.0.0, public, and non-local IPs.
    let base_spec = DesiredMentat {
        version: "0.28.0".to_string(),
        bind: "0.0.0.0".to_string(),
        port: 6379,
        http_port: None,
        universe: Some("kd-test".to_string()),
        peers: vec![],
        secret: "super-secret-mentat-key-not-link-key".to_string(),
    };
    for bind in ["0.0.0.0", "203.0.113.5", "192.168.1.99"] {
        let spec = DesiredMentat {
            bind: bind.to_string(),
            ..base_spec.clone()
        };
        assert!(
            validate_mentat_network(&spec, &ifaces, true).is_err(),
            "{bind}"
        );
    }
    let mgr = MentatManager::with_deps(ManagerDeps::custom(
        paths.clone(),
        "http://127.0.0.1:9".to_string(),
        "metal".to_string(),
        resolver,
        true,
        Arc::new(mock_lan_ifaces),
    ));
    (mgr, base_spec)
}

pub async fn reject_binds(mgr: &Arc<MentatManager>, paths: &Paths, base_spec: &DesiredMentat) {
    // Reject wildcard binding before writing secrets.
    mgr.apply_desired(Some(base_spec.clone())).await;
    assert_eq!(mgr.state().await, MentatState::Error);
    assert!(mgr.control_addr().await.is_none());
    assert!(!paths.mentat_secret_file().exists());

    // Reject wildcard binding before writing secrets.
    mgr.apply_desired(Some(DesiredMentat {
        bind: "8.8.8.8".to_string(),
        ..base_spec.clone()
    }))
    .await;
    assert_eq!(mgr.state().await, MentatState::Error);
    assert!(!paths.mentat_secret_file().exists());
}

pub async fn start_mentat(mgr: &Arc<MentatManager>) -> (DesiredMentat, u16, u16) {
    // Drops off-network peers. Secret file 0600, never leaked.
    let (ctrl_port, http_port) = pick_two_distinct_ports();
    let valid_spec = DesiredMentat {
        version: "0.28.0".to_string(),
        bind: "127.0.0.1".to_string(),
        port: ctrl_port,
        http_port: Some(http_port),
        universe: Some("kd-acct1".to_string()),
        peers: vec![
            "192.168.1.20:6379".to_string(),
            "10.99.0.5:6379".to_string(),
            "8.8.8.8:6379".to_string(),
            "not-an-addr".to_string(),
        ],
        secret: "mentat-only-secret-value-0123456789abcdef".to_string(),
    };
    mgr.apply_desired(Some(valid_spec.clone())).await;

    wait_mentat(mgr).await;
    assert_eq!(
        mgr.control_addr().await.as_deref(),
        Some(format!("127.0.0.1:{ctrl_port}").as_str())
    );
    assert_eq!(
        mgr.http_url().await.as_deref(),
        Some(format!("http://127.0.0.1:{http_port}").as_str())
    );
    (valid_spec, ctrl_port, http_port)
}

pub async fn check_secrets(
    paths: &Paths,
    mgr: &Arc<MentatManager>,
    ctrl_port: u16,
    http_port: u16,
) -> PathBuf {
    let secret_path = paths.mentat_secret_file();
    assert!(secret_path.is_file());
    let mode = fs::metadata(&secret_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "secret file must be mode 0600");

    let started: Value =
        serde_json::from_str(&fs::read_to_string(paths.mentat_dir().join("started.json")).unwrap())
            .unwrap();
    assert_eq!(started["node_ip"], "127.0.0.1");
    assert_eq!(started["port"], ctrl_port);
    assert_eq!(started["http_port"], http_port);
    assert_eq!(started["peers"], "192.168.1.20:6379");
    assert_eq!(started["secret_mode"], 0o600);
    assert_eq!(started["secret_in_argv"], false);
    assert_eq!(started["has_secret_env"], false);
    assert_eq!(started["universe"], "kd-acct1");

    // Verify MentatStatus reports live peers_seen from /status.
    let status = mgr.status().await.expect("mentat status present");
    assert_eq!(
        status,
        MentatStatus {
            state: "running".to_string(),
            control_addr: Some(format!("127.0.0.1:{ctrl_port}")),
            peers_seen: 1,
        }
    );
    secret_path
}

pub async fn check_disable(mgr: &Arc<MentatManager>, secret_path: &Path) {
    // Disabling stops the daemon and deletes its secret.
    mgr.apply_desired(None).await;
    assert_eq!(mgr.state().await, MentatState::Off);
    assert!(mgr.control_addr().await.is_none());
    assert!(
        !secret_path.exists(),
        "secret file must be deleted on disable"
    );
}

pub async fn check_revoke(mgr: &Arc<MentatManager>, secret_path: &Path, valid_spec: DesiredMentat) {
    // Revoke (401 machine_revoked) stops daemon, deletes secret.
    mgr.apply_desired(Some(valid_spec)).await;
    wait_mentat(mgr).await;
    assert!(secret_path.exists());

    mgr.cleanup_on_revoke().await;
    assert_eq!(mgr.state().await, MentatState::Off);
    assert!(
        !secret_path.exists(),
        "secret file must be deleted on machine revocation"
    );
}

pub fn check_discovery_args() {
    let store = Path::new("/tmp/loader-store");
    let catalog = Path::new("/tmp/loader-store/catalog.toml");
    let selection = Path::new("/tmp/loader-store/selection.toml");
    let listen: SocketAddrV4 = "192.168.1.10:7762".parse().unwrap();
    let static_peers = vec!["192.168.1.20:7762".to_string()];

    // Active Mentat replaces static peers.
    let mentat_args = build_loader_serve_args(
        store,
        catalog,
        selection,
        listen,
        &static_peers,
        Some("http://127.0.0.1:6380"),
        Some("5G"),
        &LoaderP2pOptions::default(),
    );
    assert!(
        mentat_args
            .windows(2)
            .any(|w| w == ["--discovery", "mentat"])
    );
    assert!(
        mentat_args
            .windows(2)
            .any(|w| w == ["--mentat-url", "http://127.0.0.1:6380"])
    );
    assert!(
        mentat_args
            .windows(2)
            .any(|w| w == ["--selection", "/tmp/loader-store/selection.toml"])
    );
    assert!(mentat_args.windows(2).any(|w| w == ["--min-free", "5G"]));
    assert!(!mentat_args.iter().any(|a| a == "--peers"));

    // Inactive Mentat uses static peers.
    let static_args = build_loader_serve_args(
        store,
        catalog,
        selection,
        listen,
        &static_peers,
        None,
        None,
        &LoaderP2pOptions::default(),
    );
    assert!(
        static_args
            .windows(2)
            .any(|w| w == ["--discovery", "static"])
    );
    assert!(
        static_args
            .windows(2)
            .any(|w| w == ["--peers", "192.168.1.20:7762"])
    );
    assert!(!static_args.iter().any(|a| a == "--mentat-url"));
}

pub async fn start_static(paths: &Paths, loader: &Arc<LoaderManager>) -> DesiredModelLoader {
    let loader_port = pick_free_port();
    let loader_spec = DesiredModelLoader {
        version: "0.2.0".to_string(),
        listen: format!("127.0.0.1:{loader_port}"),
        peers: vec!["192.168.1.20:7762".to_string()],
        ..Default::default()
    };
    let instances: Vec<DesiredInstance> = vec![];

    // Phase A: Mentat off -> model-loader uses --discovery static --peers.
    loader
        .apply_desired(Some(loader_spec.clone()), &instances)
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while loader.state().await != LoaderState::Running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(loader.state().await, LoaderState::Running);

    let started_static: Value =
        serde_json::from_str(&fs::read_to_string(paths.loader_dir().join("started.json")).unwrap())
            .unwrap();
    let argv_static: Vec<String> = started_static["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert!(
        argv_static
            .windows(2)
            .any(|w| w == ["--discovery", "static"])
    );
    assert!(
        argv_static
            .windows(2)
            .any(|w| w == ["--peers", "192.168.1.20:7762"])
    );
    assert!(!argv_static.iter().any(|a| a == "--mentat-url"));
    loader_spec
}

pub async fn switch_discovery(
    paths: &Paths,
    mentat: &Arc<MentatManager>,
    loader: &Arc<LoaderManager>,
    loader_spec: DesiredModelLoader,
) {
    // Phase B: with Mentat, loader switches to mentat discovery.
    let (ctrl_port, http_port) = pick_two_distinct_ports();
    mentat
        .apply_desired(Some(DesiredMentat {
            version: "0.28.0".to_string(),
            bind: "127.0.0.1".to_string(),
            port: ctrl_port,
            http_port: Some(http_port),
            universe: None,
            peers: vec![],
            secret: "loader-switch-secret".to_string(),
        }))
        .await;
    wait_mentat(mentat).await;

    loader.apply_desired(Some(loader_spec.clone()), &[]).await;
    let expected_url = format!("http://127.0.0.1:{http_port}");
    let mut saw_mentat = false;
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if loader.state().await == LoaderState::Running
                && let Ok(raw) = fs::read_to_string(paths.loader_dir().join("started.json"))
                && let Ok(val) = serde_json::from_str::<Value>(&raw)
                && let Some(arr) = val["args"].as_array()
            {
                let argv: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
                if argv.windows(2).any(|w| w == ["--discovery", "mentat"])
                    && argv
                        .windows(2)
                        .any(|w| w == ["--mentat-url", expected_url.as_str()])
                {
                    assert!(!argv.contains(&"--peers"));
                    saw_mentat = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        saw_mentat,
        "loader should switch to --discovery mentat when MentatManager is running"
    );
}

pub fn init_mesh(root: &Path, paths: &Paths, ctrl_port: u16, http_port: u16) {
    // Mesh initialization writes private credentials and configuration.
    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "mesh",
            "init",
            "--bind",
            "127.0.0.1",
            "--port",
            &ctrl_port.to_string(),
            "--http-port",
            &http_port.to_string(),
            "--state-dir",
            root.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run kindling mesh init");
    assert!(
        out.status.success(),
        "mesh init failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let init_json: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(init_json["config"]["bind"], "127.0.0.1");
    assert_eq!(init_json["config"]["port"], ctrl_port);
    assert_eq!(init_json["config"]["http_port"], http_port);

    let secret_path = paths.mentat_secret_file();
    let secret_raw = fs::read_to_string(&secret_path).unwrap();
    let secret_trimmed = secret_raw.trim();
    assert_eq!(
        secret_trimmed.len(),
        64,
        "256-bit hex secret must be 64 hex chars"
    );
    assert!(secret_trimmed.bytes().all(|b| b.is_ascii_hexdigit()));
    let mode = fs::metadata(&secret_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
}

pub fn check_mesh_off(root: &Path) {
    // Mesh starts in the off state.
    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "mesh",
            "status",
            "--state-dir",
            root.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run kindling mesh status");
    assert!(out.status.success());
    let status_off: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status_off["initialized"], true);
    assert_eq!(status_off["state"], "off");
    assert_eq!(status_off["secret_present"], true);
}

pub fn start_mesh(root: &Path, fake_mentatd: &Path) {
    // `kindling system mesh up` with fake_mentatd -> running.
    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "mesh",
            "up",
            "--peers",
            "127.0.0.1:6399",
            "--mentat-bin",
            fake_mentatd.to_str().unwrap(),
            "--state-dir",
            root.to_str().unwrap(),
        ])
        .output()
        .expect("run kindling mesh up");
    assert!(
        out.status.success(),
        "mesh up failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "mesh",
            "status",
            "--state-dir",
            root.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run kindling system mesh status running");
    assert!(out.status.success());
    let status_on: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status_on["state"], "running");
    assert_eq!(status_on["peers_seen"], 1);
}

pub fn start_mesh_loader(root: &Path, fake_loader: &Path, loader_port: u16, http_port: u16) {
    // `loader up` auto-detects standalone Mentat for discovery.
    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "loader",
            "up",
            "--listen",
            &format!("127.0.0.1:{loader_port}"),
            "--loader-bin",
            fake_loader.to_str().unwrap(),
            "--state-dir",
            root.to_str().unwrap(),
        ])
        .output()
        .expect("run kindling loader up");
    assert!(
        out.status.success(),
        "loader up failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "loader",
            "status",
            "--state-dir",
            root.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run kindling loader status");
    assert!(out.status.success());
    let loader_status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(loader_status["state"], "running");
    assert_eq!(loader_status["discovery"], "mentat");
    assert_eq!(
        loader_status["mentat_url"],
        format!("http://127.0.0.1:{http_port}")
    );

    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "loader",
            "peers",
            "--state-dir",
            root.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run kindling loader peers");
    assert!(out.status.success());
    let peers_json: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(peers_json["discovery"], "mentat");
    assert_eq!(peers_json["peers"].as_array().unwrap().len(), 1);
}

pub fn stop_mesh(root: &Path) {
    // Tear down loader and mesh cleanly.
    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "loader",
            "down",
            "--state-dir",
            root.to_str().unwrap(),
        ])
        .output()
        .expect("run kindling system loader down");
    assert!(out.status.success());

    let out = StdCommand::new(kindling_bin())
        .args([
            "system",
            "mesh",
            "down",
            "--state-dir",
            root.to_str().unwrap(),
        ])
        .output()
        .expect("run kindling system mesh down");
    assert!(out.status.success());
}

pub fn check_legacy() {
    // Legacy DesiredState JSON without `mentat` field still deserializes cleanly.
    let legacy_json = r#"{
        "settings": {
            "bind": "127.0.0.1",
            "port": 8080,
            "headroom_bytes": 8589934592,
            "auto_update": true
        },
        "instances": []
    }"#;
    let parsed: DesiredState = serde_json::from_str(legacy_json).unwrap();
    assert!(parsed.mentat.is_none());
}

pub fn check_redaction() {
    // DesiredMentat Debug must redact secret.
    let dm = DesiredMentat {
        version: "0.28.0".to_string(),
        bind: "192.168.1.10".to_string(),
        port: 6379,
        http_port: None,
        universe: None,
        peers: vec![],
        secret: "top-secret-should-never-print".to_string(),
    };
    let dbg = format!("{dm:?}");
    assert!(!dbg.contains("top-secret-should-never-print"));
    assert!(dbg.contains("[REDACTED]"));
}

async fn wait_mentat(mgr: &Arc<MentatManager>) {
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while mgr.state().await != MentatState::Running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(mgr.state().await, MentatState::Running);
}

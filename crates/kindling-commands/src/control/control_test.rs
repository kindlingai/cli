use super::*;
use crate::local_state::load_local_config;
use crate::proto::{GIB, MachineInventory};
use kindling_core::metrics::MetricsStore;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::RwLock;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_paths(label: &str, mode: InstallMode) -> (PathBuf, Paths) {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    // Keep path short for macOS/Linux sun_path 104-byte limit.
    let dir = std::env::temp_dir().join(format!("kd-ctl-{label}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let paths = Paths::with_root(dir.clone(), mode);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

fn dummy_probe() -> MachineProbe {
    MachineProbe {
        inventory: MachineInventory {
            hostname: "test-host".to_string(),
            os: "linux".to_string(),
            arch: "x86_64".to_string(),
            device: "Test GPU".to_string(),
            backend: "cuda".to_string(),
            device_arch: "sm_90".to_string(),
            driver: "580.0".to_string(),
            shares_host_memory: false,
            device_memory_bytes: 32 * GIB,
            host_memory_bytes: 64 * GIB,
        },
        device_free_bytes: Some(30 * GIB),
        host_available_bytes: 60 * GIB,
        class: String::new(),
        ram_step: 0,
        supported: false, // keep supervisor from trying to execute nonexistent tesserax binary
    }
}

fn sample_recipe(name: &str) -> String {
    format!(
        "name = \"{name}\"\n\n[weights]\nhf = \"kindlingai/{name}@0123456789abcdef0123456789abcdef01234567\"\n\n[serve]\ntask = \"generate\"\nserved_model_name = \"{name}\"\n"
    )
}

#[tokio::test]
async fn socket_serves_commands() {
    let (dir, paths) = temp_paths("crud", InstallMode::User);
    let probe = dummy_probe();
    let metrics = MetricsStore::new();
    let supervisor = Supervisor::new(
        paths.clone(),
        dir.join("nonexistent-tesserax"),
        "0.6.11".to_string(),
        false,
        probe.inventory.device_memory_bytes,
        probe.inventory.shares_host_memory,
        metrics,
    );
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let local_reload = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let ctx = ControlContext::new(
        paths.clone(),
        probe,
        "0.6.11".to_string(),
        Arc::clone(&supervisor),
        active_link,
        local_reload,
        shutdown_tx.clone(),
    );
    let server = tokio::spawn(run_control_server(ctx, shutdown_rx));

    let sock = paths.control_sock_file();
    for _ in 0..50 {
        if is_socket_reachable(&sock).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(is_socket_reachable(&sock).await);

    // User mode socket must be 0600.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    // GET /status
    let status = client_get_status(&sock).await.unwrap();
    assert_eq!(status.mode, "standalone");
    assert!(!status.linked);
    assert!(status.instances.is_empty());

    // POST /instances
    let mut request = AddInstanceRequest {
        id: Some("aaaa1111bbbb".to_string()),
        model_name: "demo-llm".to_string(),
        recipe_source: Some("demo-recipe".to_string()),
        recipe_toml: sample_recipe("demo-llm"),
        workload: Some("llm".to_string()),
        profile: None,
        budget_bytes: None,
        disk_bytes: None,
        gated: false,
        knobs: InstanceKnobs::default(),
        bind: Some("0.0.0.0".to_string()),
        port: Some(8091),
        p2p: None,
        p2p_seed: None,
    };
    let err = client_add_instance(&sock, &request).await.unwrap_err();
    assert!(err.to_string().contains("--host 127.0.0.1"));
    assert!(load_local_config(&paths).unwrap().is_none());

    request.bind = None;
    let added = client_add_instance(&sock, &request).await.unwrap();
    assert_eq!(added.id, "aaaa1111bbbb");
    assert_eq!(added.model_name, "demo-llm");

    // local.toml must persist the new instance and port setting.
    let cfg = load_local_config(&paths).unwrap().unwrap();
    assert_eq!(cfg.settings.port, 8091);
    assert_eq!(cfg.instances.len(), 1);

    // GET /instances shows it.
    let instances = client_get_instances(&sock).await.unwrap();
    assert_eq!(instances.len(), 1);
    assert_eq!(instances[0].instance_id, "aaaa1111bbbb");
    assert_eq!(instances[0].model_name, "demo-llm");

    // DELETE /instances/:id.
    let removed = client_delete_instance(&sock, "demo-llm").await.unwrap();
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].id, "aaaa1111bbbb");
    assert!(
        load_local_config(&paths)
            .unwrap()
            .unwrap()
            .instances
            .is_empty()
    );

    // Profile is persisted, validated, and sets the workload.
    let profiled_recipe = format!(
        "{}\n[profile.fast.serve]\ntask = \"embed\"\n",
        sample_recipe("prof-model")
    );
    let profiled = |profile: &str| AddInstanceRequest {
        id: Some("dddd1111eeee".to_string()),
        model_name: "prof-model".to_string(),
        recipe_source: None,
        recipe_toml: profiled_recipe.clone(),
        workload: None,
        profile: Some(profile.to_string()),
        budget_bytes: Some(4 * GIB),
        disk_bytes: None,
        gated: false,
        knobs: InstanceKnobs::default(),
        bind: None,
        port: None,
        p2p: None,
        p2p_seed: None,
    };
    let err = client_add_instance(&sock, &profiled("missing"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no profile `missing`"), "{err}");
    assert!(client_get_instances(&sock).await.unwrap().is_empty());
    client_add_instance(&sock, &profiled("fast")).await.unwrap();
    let cfg = load_local_config(&paths).unwrap().unwrap();
    assert_eq!(cfg.instances[0].profile.as_deref(), Some("fast"));
    assert_eq!(cfg.instances[0].workload, "embed");
    assert_eq!(cfg.instances[0].budget_bytes, 4 * GIB);
    client_delete_instance(&sock, "prof-model").await.unwrap();

    // Add two instances and test POST /stop-all.
    client_add_instance(
        &sock,
        &AddInstanceRequest {
            id: Some("bbbb1111cccc".to_string()),
            model_name: "model-a".to_string(),
            recipe_source: None,
            recipe_toml: sample_recipe("model-a"),
            workload: None,
            profile: None,
            budget_bytes: None,
            disk_bytes: None,
            gated: false,
            knobs: InstanceKnobs::default(),
            bind: None,
            port: None,
            p2p: None,
            p2p_seed: None,
        },
    )
    .await
    .unwrap();
    client_add_instance(
        &sock,
        &AddInstanceRequest {
            id: Some("cccc1111dddd".to_string()),
            model_name: "model-b".to_string(),
            recipe_source: None,
            recipe_toml: sample_recipe("model-b"),
            workload: None,
            profile: None,
            budget_bytes: None,
            disk_bytes: None,
            gated: false,
            knobs: InstanceKnobs::default(),
            bind: None,
            port: None,
            p2p: None,
            p2p_seed: None,
        },
    )
    .await
    .unwrap();
    let stopped = client_stop_all(&sock).await.unwrap();
    assert_eq!(stopped, 2);
    assert!(client_get_instances(&sock).await.unwrap().is_empty());

    // Linked mode: POST /instances fails with portal_managed.
    fs::write(paths.token_file(), "kdm_linked_token\n").unwrap();
    let err = client_add_instance(
        &sock,
        &AddInstanceRequest {
            id: None,
            model_name: "blocked".to_string(),
            recipe_source: None,
            recipe_toml: sample_recipe("blocked"),
            workload: None,
            profile: None,
            budget_bytes: None,
            disk_bytes: None,
            gated: false,
            knobs: InstanceKnobs::default(),
            bind: None,
            port: None,
            p2p: None,
            p2p_seed: None,
        },
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("Portal"),
        "expected Portal error, got: {err}"
    );

    // GET/PUT/DELETE /hf-token round-trip through the daemon (works even when linked).
    let hf0 = get_token_status(&sock).await.unwrap();
    assert!(!hf0.configured);
    let hf_set = client_set_hf_token(&sock, "hf_control_secret_9876543210")
        .await
        .unwrap();
    assert!(hf_set.configured);
    assert_eq!(hf_set.path, paths.hf_token_file());
    assert!(
        !hf_set
            .preview
            .as_deref()
            .unwrap_or("")
            .contains("9876543210")
    );
    let hf1 = get_token_status(&sock).await.unwrap();
    assert!(hf1.configured);
    let hf_cleared = client_clear_hf_token(&sock).await.unwrap();
    assert!(hf_cleared.removed);
    let hf_cleared_again = client_clear_hf_token(&sock).await.unwrap();
    assert!(!hf_cleared_again.removed);
    assert!(!get_token_status(&sock).await.unwrap().configured);

    let _ = shutdown_tx.send(true);
    let _ = server.await;
    assert!(
        !sock.exists(),
        "control.sock must be cleaned up on shutdown"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn system_socket_auth() {
    let (dir, paths) = temp_paths("sysperm", InstallMode::System);
    let probe = dummy_probe();
    let supervisor = Supervisor::new(
        paths.clone(),
        dir.join("nonexistent-tesserax"),
        "0.6.11".to_string(),
        false,
        probe.inventory.device_memory_bytes,
        probe.inventory.shares_host_memory,
        MetricsStore::new(),
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ctx = ControlContext::new(
        paths.clone(),
        probe,
        "0.6.11".to_string(),
        supervisor,
        Arc::new(RwLock::new(None)),
        Arc::new(Notify::new()),
        shutdown_tx.clone(),
    );
    let server = tokio::spawn(run_control_server(ctx, shutdown_rx));
    let sock = paths.control_sock_file();
    for _ in 0..50 {
        if is_socket_reachable(&sock).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o666);
    }

    // Current process matches daemon UID, so peer-cred authorization allows requests.
    let hf = get_token_status(&sock).await.unwrap();
    assert!(!hf.configured);

    let _ = shutdown_tx.send(true);
    let _ = server.await;
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn system_authorization_rules() {
    let allowed_gids = [350, 80]; // e.g., _kindling and admin
    let allowed_members = vec!["alice".to_string()];

    // Root and daemon user are always authorized.
    assert!(is_peer_authorized_system(
        0,
        0,
        350,
        Some("root"),
        &[0],
        &allowed_gids,
        &allowed_members
    ));
    assert!(is_peer_authorized_system(
        350,
        350,
        350,
        Some("_kindling"),
        &[350],
        &allowed_gids,
        &allowed_members
    ));
    // Primary GID match.
    assert!(is_peer_authorized_system(
        501,
        350,
        350,
        Some("bob"),
        &[350],
        &allowed_gids,
        &allowed_members
    ));
    // Supplementary GID match (e.g. admin / sudo / wheel / kindling).
    assert!(is_peer_authorized_system(
        501,
        20,
        350,
        Some("bob"),
        &[20, 80],
        &allowed_gids,
        &allowed_members
    ));
    // Group member name match.
    assert!(is_peer_authorized_system(
        502,
        20,
        350,
        Some("alice"),
        &[20],
        &allowed_gids,
        &allowed_members
    ));
    // Unprivileged user not in any allowed group is rejected.
    assert!(!is_peer_authorized_system(
        503,
        20,
        350,
        Some("guest"),
        &[20, 12],
        &allowed_gids,
        &allowed_members
    ));
}

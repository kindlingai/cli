use super::*;
use crate::local_state::load_local_config;
use crate::proto::GIB;
use kindling_testkit_commands::{sample_recipe, start_control, temp_paths};

fn add(id: Option<&str>, name: &str) -> AddInstanceRequest {
    AddInstanceRequest {
        id: id.map(str::to_owned),
        model_name: name.into(),
        recipe_source: None,
        recipe_toml: sample_recipe(name),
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
    }
}
#[tokio::test]
async fn socket_serves_commands() {
    let (dir, paths) = temp_paths("crud");
    let (sock, shutdown_tx, server) = start_control(&dir, &paths).await;
    assert!(is_socket_reachable(&sock).await);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    let status = client_get_status(&sock).await.unwrap();
    assert_eq!(status.mode, "standalone");
    assert!(!status.linked);
    assert!(status.instances.is_empty());
    let config = || load_local_config(&paths).unwrap().unwrap();
    let mut request = add(Some("aaaa1111bbbb"), "demo-llm");
    request.recipe_source = Some("demo-recipe".into());
    request.workload = Some("llm".into());
    request.bind = Some("0.0.0.0".into());
    request.port = Some(8091);
    let err = client_add_instance(&sock, &request).await.unwrap_err();
    assert!(err.to_string().contains("--host 127.0.0.1"));
    assert!(load_local_config(&paths).unwrap().is_none());

    request.bind = None;
    let added = client_add_instance(&sock, &request).await.unwrap();
    assert_eq!(added.id, "aaaa1111bbbb");
    assert_eq!(added.model_name, "demo-llm");
    let cfg = config();
    assert_eq!(cfg.settings.port, 8091);
    assert_eq!(cfg.instances.len(), 1);
    let instances = client_get_instances(&sock).await.unwrap();
    assert_eq!(instances.len(), 1);
    assert_eq!(instances[0].instance_id, "aaaa1111bbbb");
    assert_eq!(instances[0].model_name, "demo-llm");
    let removed = client_delete_instance(&sock, "demo-llm").await.unwrap();
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].id, "aaaa1111bbbb");
    assert!(config().instances.is_empty());
    let profiled = |profile: &str| {
        let mut req = add(Some("dddd1111eeee"), "prof-model");
        req.recipe_toml
            .push_str("\n[profile.fast.serve]\ntask = \"embed\"\n");
        req.profile = Some(profile.into());
        req.budget_bytes = Some(4 * GIB);
        req
    };
    let err = client_add_instance(&sock, &profiled("missing"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no profile `missing`"), "{err}");
    assert!(client_get_instances(&sock).await.unwrap().is_empty());
    client_add_instance(&sock, &profiled("fast")).await.unwrap();
    let cfg = config();
    assert_eq!(cfg.instances[0].profile.as_deref(), Some("fast"));
    assert_eq!(cfg.instances[0].workload, "embed");
    assert_eq!(cfg.instances[0].budget_bytes, 4 * GIB);
    client_delete_instance(&sock, "prof-model").await.unwrap();
    for (id, model) in [("bbbb1111cccc", "model-a"), ("cccc1111dddd", "model-b")] {
        client_add_instance(&sock, &add(Some(id), model))
            .await
            .unwrap();
    }
    let stopped = client_stop_all(&sock).await.unwrap();
    assert_eq!(stopped, 2);
    assert!(client_get_instances(&sock).await.unwrap().is_empty());
    fs::write(paths.token_file(), "kdm_linked_token\n").unwrap();
    let err = client_add_instance(&sock, &add(None, "blocked"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Portal"));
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
    let dir = kindling_testkit::temp_state_dir("sysperm");
    let paths = Paths::with_root(dir.clone(), InstallMode::System);
    paths.ensure_layout().unwrap();
    let (sock, shutdown_tx, server) = start_control(&dir, &paths).await;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o666);
    }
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

    for (uid, gid, name, groups, allowed) in [
        (0, 0, "root", &[0][..], true),
        (350, 350, "_kindling", &[350], true),
        (501, 350, "bob", &[350], true),
        (501, 20, "bob", &[20, 80], true),
        (502, 20, "alice", &[20], true),
        (503, 20, "guest", &[20, 12], false),
    ] {
        let authorized = is_peer_authorized_system(
            uid,
            gid,
            350,
            Some(name),
            groups,
            &allowed_gids,
            &allowed_members,
        );
        assert_eq!(authorized, allowed, "{name} gid={gid} groups={groups:?}");
    }
}

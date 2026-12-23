use super::*;
use crate::local_state::load_local_config;
use crate::proto::GIB;
#[cfg(unix)]
use kindling_testkit::assets::mode_of;
use kindling_testkit::commands::{sample_recipe, start_control, temp_paths};

fn add(id: Option<&str>, name: &str) -> AddInstanceRequest {
    serde_json::from_value(json!({"id":id, "model_name":name, "recipe_toml":sample_recipe(name)}))
        .unwrap()
}
#[tokio::test]
async fn socket_serves_commands() {
    let (dir, paths) = temp_paths("crud");
    let (sock, shutdown_tx, server) = start_control(&dir, &paths).await;
    assert!(is_socket_reachable(&sock).await);
    #[cfg(unix)]
    assert_eq!(mode_of(&sock), 0o600);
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
            .as_mut()
            .unwrap()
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
    assert!(!get_token_status(&sock).await.unwrap().configured);
    let hf_set = client_set_hf_token(&sock, "hf_control_secret_9876543210")
        .await
        .unwrap();
    assert!(hf_set.configured);
    assert_eq!(hf_set.path, paths.hf_token_file());
    let preview = hf_set.preview.as_deref().unwrap_or("");
    assert!(!preview.contains("9876543210"));
    assert!(get_token_status(&sock).await.unwrap().configured);
    assert!(client_clear_hf_token(&sock).await.unwrap().removed);
    assert!(!client_clear_hf_token(&sock).await.unwrap().removed);
    assert!(!get_token_status(&sock).await.unwrap().configured);

    let _ = shutdown_tx.send(true);
    let _ = server.await;
    assert!(
        !sock.exists(),
        "control.sock must be cleaned up on shutdown"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn json_recipe_requests() {
    let (dir, paths) = temp_paths("json-recipe");
    let (sock, shutdown_tx, server) = start_control(&dir, &paths).await;
    let toml = sample_recipe("json-llm");
    let flat = serde_json::to_value(crate::recipe::parse_recipe(&toml).unwrap()).unwrap();
    let json = crate::recipe::model_json(&flat, "llm", "default").unwrap();
    let request = |toml: Option<&str>| -> AddInstanceRequest {
        serde_json::from_value(
            json!({"id": "jjjj1111kkkk", "model_name": "json-llm", "recipe_toml": toml, "recipe_json": json}),
        )
        .unwrap()
    };

    // Null TOML is valid, but old engines refuse JSON alone.
    let err = client_add_instance(&sock, &request(None))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("0.8.20"), "{err}");
    assert!(load_local_config(&paths).unwrap().is_none());

    client_add_instance(&sock, &request(Some(&toml)))
        .await
        .unwrap();
    let inst = load_local_config(&paths)
        .unwrap()
        .unwrap()
        .instances
        .remove(0);
    assert_eq!(
        (inst.recipe_toml.as_str(), inst.recipe_json.as_deref()),
        (toml.as_str(), Some(json.as_str()))
    );

    let _ = shutdown_tx.send(true);
    let _ = server.await;
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn system_socket_auth() {
    let dir = kindling_testkit::temp_state_dir("sysperm");
    let paths = Paths::with_root(dir.clone(), InstallMode::System);
    paths.ensure_layout().unwrap();
    let (sock, shutdown_tx, server) = start_control(&dir, &paths).await;
    assert_eq!(mode_of(&sock), 0o666);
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

#[tokio::test]
async fn components_via_control() {
    use crate::components::{
        COMPONENT_REALMARK, ComponentError, build_http_client, export_components_from_cache,
    };
    use kindling_testkit::{assets::serve_realmark, commands::start_control_with};

    let (ring, base_url, rel_srv) = serve_realmark().await;
    let dir = kindling_testkit::temp_state_dir("ctrl-comp");
    let paths = Paths::with_root(dir.clone(), InstallMode::System);
    paths.ensure_layout().unwrap();
    let (sock, shutdown_tx, server) =
        start_control_with(&dir, &paths, base_url.clone(), ring.clone()).await;

    let installed = client_install_component(&sock, COMPONENT_REALMARK, "latest", "cpu")
        .await
        .unwrap();
    assert_eq!(installed.version, "v19");
    assert!(installed.bin_path.is_file());

    let bad = client_install_component(&sock, "not-a-component", "1.0.0", "cpu")
        .await
        .unwrap_err();
    assert!(matches!(
        bad,
        ControlComponentError::Component(ComponentError::Invalid(_))
    ));

    let client = build_http_client(&base_url).unwrap();
    let plat = kindling_release::current_platform().unwrap();
    let via_cli = ensure_component_cli(
        &client,
        &base_url,
        &paths,
        COMPONENT_REALMARK,
        "v19",
        "cpu",
        plat,
        &ring,
    )
    .await
    .unwrap();
    assert_eq!(via_cli, installed.bin_path);

    let old_ver = paths.component_version_dir(COMPONENT_REALMARK, "v18");
    fs::create_dir_all(&old_ver).unwrap();
    fs::write(old_ver.join("ripal.py"), b"old").unwrap();
    let pruned = prune_components_cli(&paths, 1).await.unwrap();
    assert_eq!(pruned.removed.len(), 1);
    assert_eq!(pruned.removed[0].version, "v18");

    let bundle = dir.join("realmark.tar.gz");
    export_components_from_cache(&paths, &[COMPONENT_REALMARK.to_string()], &bundle, &ring)
        .unwrap();
    let dst_dir = kindling_testkit::temp_state_dir("ctrl-import");
    let dst_paths = Paths::with_root(dst_dir.clone(), InstallMode::System);
    dst_paths.ensure_layout().unwrap();
    let (_, dst_tx, dst_srv) =
        start_control_with(&dst_dir, &dst_paths, base_url.clone(), ring.clone()).await;
    let imported = import_components_cli(&bundle, &dst_paths, &ring)
        .await
        .unwrap();
    assert_eq!(imported.len(), 1);
    assert_eq!(imported[0].name, COMPONENT_REALMARK);
    assert!(imported[0].bin_path.is_file());

    let _ = dst_tx.send(true);
    let _ = dst_srv.await;
    let _ = shutdown_tx.send(true);
    let _ = server.await;

    #[cfg(unix)]
    {
        use crate::paths::set_mode;
        let comp_root = paths.components_dir();
        let rm_dir = paths.component_dir(COMPONENT_REALMARK);
        set_mode(&rm_dir, 0o555).unwrap();
        set_mode(&comp_root, 0o555).unwrap();
        if fs::create_dir(comp_root.join("probe")).is_err() {
            let cached = ensure_component_cli(
                &client,
                &base_url,
                &paths,
                COMPONENT_REALMARK,
                "v19",
                "cpu",
                plat,
                &ring,
            )
            .await
            .unwrap();
            assert_eq!(cached, installed.bin_path);

            let denied = ensure_component_cli(
                &client, &base_url, &paths, "tesserax", "0.8.16", "cpu", plat, &ring,
            )
            .await
            .unwrap_err()
            .to_string();
            assert!(denied.contains("permission denied"), "{denied}");
            assert!(denied.contains("sudo -u"), "{denied}");
        }
        set_mode(&comp_root, 0o755).unwrap();
        set_mode(&rm_dir, 0o755).unwrap();
    }

    rel_srv.abort();
    let _ = fs::remove_dir_all(&dst_dir);
    let _ = fs::remove_dir_all(&dir);
}

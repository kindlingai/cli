use super::*;
pub(crate) use kindling_testkit::donate::loader::*;
pub async fn reject_listen(loader: &Arc<LoaderManager>) {
    // Verify off-network listen is refused.
    loader
        .apply_desired(
            Some(DesiredModelLoader {
                version: "0.2.0".to_string(),
                listen: "8.8.8.8:7762".to_string(),
                peers: vec![],
                ..Default::default()
            }),
            &[],
        )
        .await;
    assert_eq!(loader.state().await, LoaderState::Error);
}

fn check_selection(started: &Value, loader: &Arc<LoaderManager>) {
    assert_eq!(started["has_hf_token"], Value::Bool(false));
    assert_eq!(
        started["peers"],
        Value::String("192.168.50.20:7762".to_string())
    );
    let args: Vec<&str> = started["args"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    // Passing empty `selection.toml` prevents eager mirroring of the full catalog.
    let sel_idx = args.iter().position(|a| *a == "--selection").unwrap();
    assert_eq!(
        std::path::Path::new(args[sel_idx + 1]),
        loader.selection_file().as_path()
    );
    assert_eq!(
        fs::read_to_string(loader.selection_file()).unwrap().trim(),
        "wanted = []"
    );
}

fn check_catalog(loader: &Arc<LoaderManager>) {
    // catalog.toml is valid model-loader v0.2.0, excluding gated repos.
    let cat_raw = fs::read_to_string(loader.catalog_file()).unwrap();
    let cat: LoaderCatalog = toml::from_str(&cat_raw).unwrap();
    assert_eq!(cat.models.len(), 1);
    assert_eq!(cat.models[0].name, "Qwen--Qwen3-0.6B");
    assert_eq!(cat.models[0].revision, REV_A);
    assert_eq!(cat.models[0].source.kind.as_deref(), Some("huggingface"));
    assert_eq!(
        cat.models[0].source.repo.as_deref(),
        Some("Qwen/Qwen3-0.6B")
    );

    // Verify `PUT /requests/{name}` and `GET /catalog` over the socket.
    {
        let mut s = UnixStream::connect(loader.socket_file()).unwrap();
        let body = r#"{"model":"Qwen--Qwen3-0.6B"}"#;
        let req = format!(
            "PUT /requests/Qwen--Qwen3-0.6B HTTP/1.0\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        s.write_all(req.as_bytes()).unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        assert!(out.contains("200 OK"), "PUT /requests failed: {out}");
    }
}

pub async fn serve_models(
    supervisor: &Arc<Supervisor>,
    open_inst: DesiredInstance,
    gated_inst: DesiredInstance,
    loader_spec: DesiredModelLoader,
) {
    // Now apply open and gated instances to Supervisor.
    supervisor
        .apply_desired(DesiredState {
            instances: vec![open_inst.clone(), gated_inst.clone()],
            model_loader: Some(loader_spec),
            ..DesiredState::default()
        })
        .await;

    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while supervisor.running_endpoints().await.len() < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(supervisor.running_endpoints().await.len(), 2);
}

pub fn check_child_env(paths: &Paths) {
    // Check child environments dumped by fake_tesserax!
    let open_env: Value = serde_json::from_str(
        &fs::read_to_string(paths.instance_dir("open00000001").join("serve_env.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        open_env["model_loader_store"].as_str(),
        Some(paths.loader_dir().to_str().unwrap()),
        "non-gated instance must receive MODEL_LOADER_STORE"
    );

    let gated_env: Value = serde_json::from_str(
        &fs::read_to_string(paths.instance_dir("gate00000002").join("serve_env.json")).unwrap(),
    )
    .unwrap();
    assert!(
        gated_env["model_loader_store"].is_null(),
        "gated instance must NOT receive MODEL_LOADER_STORE"
    );
}

pub fn remove_model(paths: &Paths) {
    // Verify scan_weights_dir scans <state>/loader/models/* and process_remove_weights sends DELETE.
    let model_name = loader_model_name("Qwen/Qwen3-0.6B");
    let model_dir = paths.loader_dir().join("models").join(&model_name);
    fs::create_dir_all(&model_dir).unwrap();
    fs::write(model_dir.join("weights.bin"), vec![0u8; 4096]).unwrap();

    let scanned = scan_weights_dir(paths);
    assert_eq!(scanned.get("Qwen/Qwen3-0.6B"), Some(&4096));

    // Undesired weights: `DELETE /requests/...` and remove the dir.
    let removed = process_remove_weights(
        paths,
        &["Qwen/Qwen3-0.6B".to_string()],
        &[],
        &Default::default(),
    );
    assert!(removed);
    assert!(!model_dir.exists());
    let deleted_log = fs::read_to_string(paths.loader_dir().join("deleted_requests.log")).unwrap();
    assert!(
        deleted_log.lines().any(|l| l == "Qwen--Qwen3-0.6B"),
        "expected DELETE /requests/Qwen--Qwen3-0.6B, got: {deleted_log}"
    );
}

pub async fn disable_loader(supervisor: &Arc<Supervisor>, loader: &Arc<LoaderManager>) {
    // Teardown on model_loader: None.
    supervisor
        .apply_desired(DesiredState {
            instances: vec![],
            model_loader: None,
            ..DesiredState::default()
        })
        .await;
    assert_eq!(loader.state().await, LoaderState::Off);
}

pub fn check_p2p(started: &Value) {
    let args: Vec<String> = started["args"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    assert!(!args.contains(&"--no-p2p".to_string()));
    assert!(args.contains(&"--p2p-seed".to_string()));
    assert!(args.contains(&"--p2p-port-map".to_string()));
    assert!(args.windows(2).any(|w| w == ["--p2p-rate", "50M"]));
    assert!(args.windows(2).any(|w| w == ["--p2p-seed-rate", "10M"]));
    assert!(args.windows(2).any(|w| w == ["--p2p-port", "6881"]));
    assert_eq!(started["models_count"], Value::Number(2.into()));
}

pub async fn start_loader(
    loader: &Arc<LoaderManager>,
    paths: &Paths,
) -> (DesiredInstance, DesiredInstance, DesiredModelLoader) {
    let (open_inst, gated_inst, loader_spec) = loader_models();

    // Start loader first and wait until it reaches Running.
    loader
        .apply_desired(
            Some(loader_spec.clone()),
            &[open_inst.clone(), gated_inst.clone()],
        )
        .await;
    let started = running_loader(loader, paths).await;
    check_selection(&started, loader);
    check_catalog(loader);
    (open_inst, gated_inst, loader_spec)
}

pub fn check_magnets(loader: &LoaderManager) {
    let cat_raw = fs::read_to_string(loader.catalog_file()).unwrap();
    assert!(!cat_raw.contains("meta-llama"));
    let cat: LoaderCatalog = toml::from_str(&cat_raw).unwrap();
    assert_eq!(cat.models.len(), 2);
}

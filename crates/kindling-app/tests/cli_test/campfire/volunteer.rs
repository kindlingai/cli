use super::*;

pub(crate) use kindling_testkit::campfire::volunteer::*;

pub async fn register_device(hw_client: &CampfireHwClient) -> (HardwareDeviceProfile, String) {
    let device = HardwareDeviceProfile {
        class: "metal/applegpu_g16c".to_string(),
        backend: "metal".to_string(),
        arch: "applegpu_g16c".to_string(),
        name: "Apple M4 Max".to_string(),
        driver: "15.3".to_string(),
        memory_bytes: 64 * (1u64 << 30),
        os: "macos".to_string(),
        cpu_arch: "aarch64".to_string(),
        gpu_spec: "0".to_string(),
        fingerprint: "fp-loop".to_string(),
    };

    let (device_id, _) = hw_client
        .register_device(
            &device,
            "idle",
            "",
            &HwTelemetry {
                gpu_util_pct: Some(2),
                vram_used_mib: Some(128),
            },
        )
        .await
        .unwrap();
    assert_eq!(device_id, "dev-42");
    (device, device_id)
}

pub fn check_completion(state: &Mutex<MockCampfireState>, c1: CycleOutcome) {
    assert!(matches!(
        c1,
        CycleOutcome::Executed(JobOutcome::Finished { exit_code: 0, .. })
    ));

    {
        let st = state.lock().unwrap();
        assert_eq!(st.registered, 1);
        assert_eq!(st.claims, 1);
        assert!(st.heartbeats >= 1, "expected at least 1 heartbeat");
        assert_eq!(st.uploaded_results.len(), 1);
        assert_eq!(st.uploaded_results[0]["outcome"], "pass");
        assert_eq!(st.uploaded_results[0]["protocol"], 1);
        assert!(st.releases.is_empty());
    }
}

pub fn check_release(state: &Mutex<MockCampfireState>, c2: CycleOutcome, elapsed: Duration) {
    assert!(
        matches!(c2, CycleOutcome::Executed(JobOutcome::Preempted { .. })),
        "expected Preempted, got {c2:?}"
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "preemption took too long ({elapsed:?}), child was not stopped cleanly"
    );

    {
        let st = state.lock().unwrap();
        assert_eq!(st.claims, 2);
        assert_eq!(
            st.uploaded_results.len(),
            1,
            "preempted job must not upload result"
        );
        assert_eq!(st.releases.len(), 1);
        assert_eq!(st.releases[0].0, "preempted_by_owner");
    }
}

pub async fn exchange_credentials(dir: &Path, client: &Client, base_url: &str) {
    // Direct kdu_* exchange helper
    let exchanged = exchange_cli_token(client, base_url, "kdu_test_user_token")
        .await
        .unwrap();
    assert_eq!(exchanged.key, "eq_minted_key_999");
    assert_eq!(exchanged.handle.as_deref(), Some("alice"));

    // Persist credentials.json round-trip
    let cred_path = dir.join("credentials.json");
    save_credentials_file(
        &cred_path,
        &UserCredentials {
            token: Some("kdu_test_user_token".to_string()),
            campfire_key: Some(exchanged.key.clone()),
            campfire_handle: exchanged.handle.clone(),
            ..UserCredentials::default()
        },
    )
    .unwrap();
    let loaded = load_credentials_file(&cred_path).unwrap().unwrap();
    assert_eq!(loaded.campfire_key.as_deref(), Some("eq_minted_key_999"));
}

pub async fn enable_donate(dir: &Path, paths: &Paths, base_url: &str) -> PathBuf {
    // Standalone donate on -> local.toml -> status -> off
    let key_file = dir.join("campfire.key");
    fs::write(&key_file, "eq_minted_key_999\n").unwrap();

    let (view_on, warn) = configure_local_donate_on(
        paths,
        75,
        Some("22:00-06:00"),
        30,
        Some(base_url),
        Some(&key_file),
    )
    .await
    .unwrap();
    assert!(warn.is_none());
    assert!(view_on.enabled);
    assert_eq!(view_on.pct, Some(75));
    assert_eq!(view_on.hours.as_deref(), Some("22:00-06:00"));
    assert_eq!(view_on.cache_gb, Some(30));
    assert!(view_on.key_cached);
    key_file
}

pub fn check_desired(paths: &Paths) {
    // Verify local.toml compiles into DesiredState.donate
    let local_cfg = load_local_config(paths).unwrap().unwrap();
    let desired = local_cfg.to_desired_state(64 * (1u64 << 30), true);
    let desired_donate = desired
        .donate
        .expect("local.toml should populate DesiredDonate");
    assert_eq!(desired_donate.pct, 75);
    assert_eq!(desired_donate.cache_gb, 30);
    assert_eq!(desired_donate.hours.unwrap().start_min, 22 * 60);
}

pub async fn check_status(paths: &Paths, base_url: &str, key_file: &Path) {
    // Campfire status report against mock API
    let status = collect_campfire_status(paths, Some(base_url), Some(key_file))
        .await
        .unwrap();
    assert!(status.authenticated);
    assert_eq!(status.handle.as_deref(), Some("alice"));
    assert_eq!(status.uploaded_pieces, Some(42));
    assert_eq!(status.registered_hw_runners, 1);
    assert!(status.donate.enabled);
}

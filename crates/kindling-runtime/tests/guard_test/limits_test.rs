use kindling_core::machine::parse_machine_json;
use kindling_core::proto::default_headroom_bytes;
use kindling_runtime::guard::{
    GIB, LiveFetchSample, METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES, TesseraxSizeDevice,
    TesseraxSizeOutput, effective_free_bytes, effective_headroom_bytes, fits_live_free,
    is_valid_weight_repo, live_free_fits, parse_cgroup_v2_path, parse_fetch_progress_line,
    watchdog_threshold_bytes,
};

#[test]
fn free_memory() {
    // Shared-host CUDA/ROCm takes min(device_free, host_avail).
    let cuda_shared = parse_machine_json(
        r#"{"os":"linux","arch":"aarch64","device":"GB10","backend":"cuda","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":80.0,"host_memory_gb":128.0,"host_available_gb":60.0}"#,
        "spark".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&cuda_shared), 60 * GIB);
    assert!(live_free_fits(50 * GIB, 8 * GIB, &cuda_shared));
    assert!(!live_free_fits(55 * GIB, 8 * GIB, &cuda_shared));

    // Metal with null device_free_gb falls back to host_available_bytes.
    let metal_null = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"M4 Pro","backend":"metal","shares_host_memory":true,"device_memory_gb":48.0,"device_free_gb":null,"host_memory_gb":48.0,"host_available_gb":30.0}"#,
        "mac".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&metal_null), 30 * GIB);

    // Null device_free_gb falls back to device_memory_bytes (size.rs).
    let discrete_null = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"RTX 5090","backend":"cuda","shares_host_memory":false,"device_memory_gb":32.0,"device_free_gb":null,"host_memory_gb":64.0,"host_available_gb":40.0}"#,
        "box".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&discrete_null), 32 * GIB);
}

#[test]
fn cgroup_paths() {
    // `/proc/self/cgroup` v2 parsing.
    assert_eq!(
        parse_cgroup_v2_path("0::/system.slice/kindling.service\n"),
        Some("system.slice/kindling.service".to_string())
    );
    assert_eq!(parse_cgroup_v2_path("1:name=systemd:/foo\n"), None);
}

#[test]
fn valid_repos() {
    // Weight repo allowlist regex + traversal rejection.
    assert!(is_valid_weight_repo("kindlingai/inkling-2-mini_v1.0"));
    for repo in [
        "../x",
        "kindlingai/..",
        "kindlingai/a..b",
        ".hidden/repo",
        "a/b/c",
        "only-one-segment",
    ] {
        assert!(!is_valid_weight_repo(repo), "{repo}");
    }
}

#[test]
fn fetch_samples() {
    let qwen = "kindlingai/Qwen4-35B-A3B";
    let foo = "kindlingai/foo";
    let start = "\r\x1b[2K\x1b[?7ldownload kindlingai/Qwen4-35B-A3B 0.0 B/24.2 GB 0%\x1b[?7h";
    let progress = "download kindlingai/Qwen4-35B-A3B 1.5 GB/24.2 GB 6%";
    let bytes = "download kindlingai/Qwen4-35B-A3B: 24159191040 bytes";
    let fields = "download kindlingai/foo total_bytes=4294967296 done_bytes=1024";
    let json = r#"{"repo":"kindlingai/foo","done":512,"total":2147483648}"#;
    for (line, repo, done, total) in [
        (start, qwen, Some(0), 24_200_000_000),
        (progress, qwen, Some(1_500_000_000), 24_200_000_000),
        (bytes, qwen, None, 24_159_191_040),
        (fields, foo, Some(1024), 4_294_967_296),
        (json, foo, Some(512), 2_147_483_648),
    ] {
        let sample = LiveFetchSample {
            repo: Some(repo.to_string()),
            done,
            total,
        };
        assert_eq!(parse_fetch_progress_line(line), Some(sample), "{line}");
    }
    for line in [
        "download kindlingai/Qwen4-35B-A3B > dense/shard.safetensors 50.0 MB/500.0 MB 10%",
        "download kindlingai/Qwen4-35B-A3B",
    ] {
        assert_eq!(parse_fetch_progress_line(line), None, "{line}");
    }
}

#[test]
fn metal_reserve() {
    // Metal effective headroom avoids double-counting macOS's built-in OS reservation.
    let mac_16gb = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"Apple M4","backend":"metal","shares_host_memory":true,"device_memory_gb":10.7,"device_free_gb":4.0,"host_memory_gb":16.0,"host_available_gb":4.0}"#,
        "mac16".into(),
    )
    .unwrap();
    assert_eq!(effective_headroom_bytes(4 * GIB, &mac_16gb), 0);
    let mac_16gb_size = TesseraxSizeOutput {
        need: 11_132_104_192, // 10.37 GiB
        ple: 0,
        host_need: 0,
        fits: true,
        headroom: 350_000_000,
        device: TesseraxSizeDevice {
            backend: "metal".to_string(),
            integrated: true,
            total: 11_489_037_517,
            free: Some(11_489_037_517),
        },
        host: Default::default(),
    };
    let (fits_16, _, eff_hr_16) =
        fits_live_free(mac_16gb_size.need, 4 * GIB, 0, &mac_16gb_size, &mac_16gb);
    assert!(fits_16);
    assert_eq!(eff_hr_16, 0);
}

#[test]
fn watchdog_thresholds() {
    // Respect Metal reserve and the 512 MiB emergency floor.
    let mac_m5 = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"Apple M5","backend":"metal","shares_host_memory":true,"device_memory_gb":11.8,"device_free_gb":2.6,"host_memory_gb":16.0,"host_available_gb":2.6}"#,
        "mac-m5".into(),
    )
    .unwrap();
    let cuda_box = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"RTX 4090","backend":"cuda","shares_host_memory":false,"device_memory_gb":24.0,"device_free_gb":20.0,"host_memory_gb":64.0,"host_available_gb":40.0}"#,
        "cuda".into(),
    )
    .unwrap();
    // CUDA uses headroom / 2, and 0 disables eviction.
    assert_eq!(watchdog_threshold_bytes(8 * GIB, Some(&cuda_box)), 4 * GIB);
    assert_eq!(watchdog_threshold_bytes(0, Some(&cuda_box)), 0);
    assert_eq!(watchdog_threshold_bytes(8 * GIB, None), 4 * GIB);
    // 4.2 GiB reserved. Headroom 4 GiB: 512 MiB floor.
    assert_eq!(
        watchdog_threshold_bytes(4 * GIB, Some(&mac_m5)),
        METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES
    );
    // Default 2 GiB headroom: 512 MiB floor (< 2.6 GiB).
    let m5_default_hr = default_headroom_bytes(mac_m5.inventory.device_memory_bytes, true);
    let m5_default_thresh = watchdog_threshold_bytes(m5_default_hr, Some(&mac_m5));
    assert!(m5_default_thresh >= METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES);
    assert!(m5_default_thresh < (2.6 * GIB as f64) as u64);
    // Legacy 8 GiB headroom: effective 3.8, threshold 1.9 GiB.
    let m5_legacy_thresh = watchdog_threshold_bytes(8 * GIB, Some(&mac_m5));
    assert!(m5_legacy_thresh < (2.6 * GIB as f64) as u64);
    // - headroom 0 disables watchdog even on Metal.
    assert_eq!(watchdog_threshold_bytes(0, Some(&mac_m5)), 0);
}

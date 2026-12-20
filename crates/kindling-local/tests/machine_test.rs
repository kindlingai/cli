use kindling_local::machine::{gb_to_bytes, parse_machine_json};
use kindling_testkit::fake_tesserax_bin;
use std::process::Command;
#[test]
fn nullable_device_free() {
    let json = r#"{"os":"linux","arch":"aarch64","device":"NVIDIA GB10","backend":"cuda","device_arch":"sm_121","driver":"580.95","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":null,"host_memory_gb":128.0,"host_available_gb":96.5}"#;
    let probe = parse_machine_json(json, "spark-1".to_string()).expect("parse machine json");
    assert!(probe.supported);
    assert_eq!(probe.device_free_bytes, None);
    assert_eq!(probe.inventory.device_memory_bytes, gb_to_bytes(128.0));
    assert_eq!(probe.host_available_bytes, gb_to_bytes(96.5));
    check_cpu();
    legacy_host();
    discover_machine();
}

fn check_cpu() {
    let cpu_json = r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"cpu","device_arch":"","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#;
    let cpu_probe = parse_machine_json(cpu_json, "cpu-box".to_string()).expect("parse cpu json");
    assert!(!cpu_probe.supported);

    // CPU `host` backend serves, but no GPU Campfire encoding.
    let host_json = r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#;
    let host_probe =
        parse_machine_json(host_json, "host-box".to_string()).expect("parse host json");
    assert!(host_probe.supported);
    assert!(host_probe.inventory.shares_host_memory);
    assert_eq!(host_probe.inventory.device_memory_bytes, gb_to_bytes(32.0));
    assert_eq!(host_probe.device_free_bytes, Some(gb_to_bytes(16.0)));
    assert!(kindling_core::machine::is_supported_backend("host"));
    assert!(!kindling_core::machine::is_supported_gpu_backend("host"));
}

fn legacy_host() {
    // Legacy/partial host JSON (device_memory_gb=0, device_free_gb=null) normalizes to host RAM.
    let host_legacy_json = r#"{"os":"linux","arch":"aarch64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":false,"device_memory_gb":0.0,"device_free_gb":null,"host_memory_gb":64.0,"host_available_gb":40.0}"#;
    let host_legacy =
        parse_machine_json(host_legacy_json, "arm-box".to_string()).expect("parse host legacy");
    assert!(host_legacy.supported);
    assert!(host_legacy.inventory.shares_host_memory);
    assert_eq!(host_legacy.inventory.device_memory_bytes, gb_to_bytes(64.0));
    assert_eq!(host_legacy.device_free_bytes, Some(gb_to_bytes(40.0)));
}

fn discover_machine() {
    // Exercise OnceLock JSON discovery and `fake_tesserax machine`.
    let bin = fake_tesserax_bin();
    assert!(
        bin.is_file(),
        "fake_tesserax binary must exist at {}",
        bin.display()
    );
    let out = Command::new(&bin)
        .arg("machine")
        .output()
        .expect("run fake_tesserax machine");
    assert!(out.status.success());
    let parsed = parse_machine_json(&String::from_utf8_lossy(&out.stdout), "fake-host".into())
        .expect("parse fake_tesserax machine output");
    assert!(parsed.supported);
}

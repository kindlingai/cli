use super::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

#[test]
fn finds_first_candidate() {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kindling-smi-test-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let missing = dir.join("missing-smi");
    let local_bin = dir.join("nvidia-smi");
    fs::write(&local_bin, b"#!/bin/sh\n").unwrap();
    let missing_s = missing.to_string_lossy().into_owned();
    let local_s = local_bin.to_string_lossy().into_owned();
    assert_eq!(
        find_nvidia_smi_in(&[missing_s.as_str(), local_s.as_str()]),
        Some(local_s.as_str())
    );
    assert_eq!(find_nvidia_smi_in(&[missing_s.as_str()]), None);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn parses_smi_max() {
    assert_eq!(
        parse_nvidia_smi_utilization("3\n42\n15\n"),
        NvidiaUtilParse::Percent(42)
    );
    assert_eq!(
        parse_nvidia_smi_utilization("[N/A]\n"),
        NvidiaUtilParse::NotAvailable
    );
    assert_eq!(
        parse_nvidia_smi_utilization("not-a-number\n"),
        NvidiaUtilParse::Invalid
    );
    assert_eq!(parse_nvidia_smi_utilization(""), NvidiaUtilParse::Invalid);
}

#[cfg(unix)]
#[tokio::test]
async fn na_fallback_opt() {
    use std::os::unix::fs::PermissionsExt;
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kindling-smi-na-test-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let smi = dir.join("nvidia-smi");
    // GB10-style: utilization N/A, one foreign compute app.
    fs::write(
        &smi,
        "#!/bin/sh\ncase \"$1\" in --query-gpu=*) echo '[N/A]';; *) echo 4242;; esac\n",
    )
    .unwrap();
    fs::set_permissions(&smi, fs::Permissions::from_mode(0o755)).unwrap();
    let smi = smi.to_string_lossy().into_owned();

    assert_eq!(probe_cuda(&smi, None).await, None);
    assert_eq!(probe_cuda(&smi, Some(&|_| false)).await, Some(100));
    assert_eq!(probe_cuda(&smi, Some(&|_| true)).await, Some(0));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn filters_descendant_apps() {
    assert_eq!(parse_compute_pids("").unwrap(), Vec::<u32>::new());
    assert_eq!(parse_compute_pids("100\n200\n").unwrap(), vec![100, 200]);
    assert!(parse_compute_pids("error: driver").is_none());

    let parents: HashMap<u32, u32> = HashMap::from([(200, 100), (300, 200), (400, 1)]);
    assert!(is_descendant_with(100, 100, |p| parents.get(&p).copied()));
    assert!(is_descendant_with(300, 100, |p| parents.get(&p).copied()));
    assert!(!is_descendant_with(400, 100, |p| parents.get(&p).copied()));
}

#[test]
fn rocm_reads_max() {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kindling-rocm-test-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("card0/device")).unwrap();
    fs::create_dir_all(dir.join("card1/device")).unwrap();
    fs::create_dir_all(dir.join("card0-DP-1/device")).unwrap();
    fs::write(dir.join("card0/device/gpu_busy_percent"), "8\n").unwrap();
    fs::write(dir.join("card1/device/gpu_busy_percent"), "37\n").unwrap();
    fs::write(dir.join("card0-DP-1/device/gpu_busy_percent"), "99\n").unwrap();

    assert_eq!(rocm_busy_in(&dir), Some(37));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ioreg_parses_device_utilization() {
    let sample = r#"
          "PerformanceStatistics" = {"Device Utilization %"=7,"Renderer Utilization %"=2}
          "PerformanceStatistics" = {"Device Utilization %" = 23, "Tiler Utilization %"=1}
        "#;
    assert_eq!(parse_ioreg_utilization(sample), Some(23));
    assert_eq!(parse_ioreg_utilization("no utilization here"), None);
}

#[test]
fn parses_xpu_output() {
    let dump = "\
IGSC warning on /dev/mei0
Timestamp, DeviceId, GPU Utilization (%)
14:23:01.123, 0, 14.60
";
    assert_eq!(parse_xpu_smi_dump(dump), Some(15));
    assert_eq!(
        parse_xpu_smi_dump("Timestamp, DeviceId, GPU Utilization (%)\n14:23:01, 0, N/A\n"),
        None
    );

    let stats = r#"
Permission denied on /dev/mei0
{
  "device_id": 0,
  "device_level": [
    {"metrics_type": "XPUM_STATS_GPU_UTILIZATION", "value": "N/A"},
    {"metrics_type": "XPUM_STATS_ENGINE_GROUP_COMPUTE_ALL_UTILIZATION", "value": 9.4}
  ]
}
"#;
    assert_eq!(parse_xpu_stats(stats), Some(9));
    assert_eq!(
        parse_xpu_stats(
            r#"{"device_level":[{"metrics_type":"XPUM_STATS_GPU_UTILIZATION","value":"N/A"}]}"#
        ),
        None
    );
}

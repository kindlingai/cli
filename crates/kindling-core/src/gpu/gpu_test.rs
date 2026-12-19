use super::*;
use kindling_testkit_core::host::*;
use std::collections::HashMap;
#[test]
fn finds_first_candidate() {
    let (dir, missing, local) = smi_files();
    assert_eq!(
        find_nvidia_smi_in(&[&missing, &local]),
        Some(local.as_str())
    );
    assert_eq!(find_nvidia_smi_in(&[&missing]), None);
    let _ = fs::remove_dir_all(dir);
}
#[test]
fn parses_smi_max() {
    use NvidiaUtilParse::*;
    for (input, expected) in [
        ("3\n42\n15\n", Percent(42)),
        ("[N/A]\n", NotAvailable),
        ("not-a-number\n", Invalid),
        ("", Invalid),
    ] {
        assert_eq!(parse_nvidia_smi_utilization(input), expected);
    }
}
#[cfg(unix)]
#[tokio::test]
async fn na_fallback_opt() {
    let (dir, smi) = smi_unavailable();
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
    let dir = rocm_cards();
    assert_eq!(rocm_busy_in(&dir), Some(37));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ioreg_parses_device_utilization() {
    assert_eq!(parse_ioreg_utilization(IOREG), Some(23));
    assert_eq!(parse_ioreg_utilization("no utilization here"), None);
}

#[test]
fn parses_xpu_output() {
    assert_eq!(parse_xpu_smi_dump(XPU_DUMP), Some(15));
    assert_eq!(
        parse_xpu_smi_dump("Timestamp, DeviceId, GPU Utilization (%)\n14:23:01, 0, N/A\n"),
        None
    );

    assert_eq!(parse_xpu_stats(XPU_STATS), Some(9));
    assert_eq!(
        parse_xpu_stats(
            r#"{"device_level":[{"metrics_type":"XPUM_STATS_GPU_UTILIZATION","value":"N/A"}]}"#
        ),
        None
    );
}

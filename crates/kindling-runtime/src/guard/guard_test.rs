use super::*;
use crate::proto::MachineInventory;

fn rtx_3090_probe(free_gib: u64) -> MachineProbe {
    MachineProbe {
        inventory: MachineInventory {
            hostname: "rtx3090".to_string(),
            os: "linux".to_string(),
            arch: "x86_64".to_string(),
            device: "NVIDIA GeForce RTX 3090".to_string(),
            backend: "cuda".to_string(),
            device_arch: "sm_86".to_string(),
            driver: "550.54".to_string(),
            shares_host_memory: false,
            device_memory_bytes: 24 * GIB,
            host_memory_bytes: 64 * GIB,
            class: None,
            ram_step: None,
        },
        device_free_bytes: Some(free_gib * GIB),
        host_available_bytes: 48 * GIB,
        supported: true,
        class: String::new(),
        ram_step: 0,
    }
}

fn size_output(need_gib: u64, free_gib: u64) -> TesseraxSizeOutput {
    TesseraxSizeOutput {
        need: need_gib * GIB,
        ple: 0,
        host_need: 0,
        fits: need_gib <= free_gib,
        headroom: 0,
        device: TesseraxSizeDevice {
            backend: "cuda".to_string(),
            integrated: false,
            total: 24 * GIB,
            free: Some(free_gib * GIB),
        },
        host: TesseraxSizeHost {
            total: 64 * GIB,
            available: Some(48 * GIB),
        },
    }
}

#[test]
fn raised_need_fits() {
    let probe = rtx_3090_probe(22);
    let size = size_output(18, 22);
    let knobs = InstanceKnobs {
        max_model_len: Some(32768),
        ..Default::default()
    };
    // Need 18 over budget 14 still fits 24 total.
    let res = evaluate_size_admission(&knobs, None, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe);
    assert_eq!(res, Ok(Some(18 * GIB)));

    // Also works when slots or kv_cache_tokens is overridden.
    let knobs_slots = InstanceKnobs {
        slots: Some(4),
        ..Default::default()
    };
    assert_eq!(
        evaluate_size_admission(
            &knobs_slots,
            None,
            14 * GIB,
            0,
            2 * GIB,
            24 * GIB,
            &size,
            &probe,
        ),
        Ok(Some(18 * GIB))
    );
    let knobs_kv = InstanceKnobs {
        kv_cache_tokens: Some(65536),
        ..Default::default()
    };
    assert_eq!(
        evaluate_size_admission(
            &knobs_kv,
            None,
            14 * GIB,
            0,
            2 * GIB,
            24 * GIB,
            &size,
            &probe,
        ),
        Ok(Some(18 * GIB))
    );
}

fn admit(
    knobs: &InstanceKnobs,
    numeric_override: Option<bool>,
    budget_gb: u64,
    hr_gb: u64,
    size: &TesseraxSizeOutput,
    probe: &MachineProbe,
) -> std::result::Result<Option<u64>, AdmissionFailure> {
    evaluate_size_admission(
        knobs,
        numeric_override,
        budget_gb * GIB,
        0,
        hr_gb * GIB,
        24 * GIB,
        size,
        probe,
    )
}

#[test]
fn raised_need_rejected() {
    let knobs = InstanceKnobs {
        max_model_len: Some(65536),
        ..Default::default()
    };
    let e1 = admit(
        &knobs,
        None,
        14,
        2,
        &size_output(23, 23),
        &rtx_3090_probe(23),
    )
    .unwrap_err();
    assert_eq!(
        (e1.reason, e1.need_bytes),
        (InstanceReason::NoFit, Some(23 * GIB))
    );
    let e2 = admit(
        &knobs,
        None,
        14,
        2,
        &size_output(18, 19),
        &rtx_3090_probe(19),
    )
    .unwrap_err();
    assert_eq!(
        (e2.reason, e2.need_bytes),
        (InstanceReason::NoFit, Some(18 * GIB))
    );

    // Discrete GPU: VRAM fits, PLE exceeds host RAM.
    let mut ple = size_output(16, 22);
    ple.ple = 56 * GIB;
    let e3 = admit(
        &InstanceKnobs::default(),
        None,
        20,
        0,
        &ple,
        &rtx_3090_probe(22),
    )
    .unwrap_err();
    assert_eq!(e3.reason, InstanceReason::NoFit);
    assert!(e3.detail.contains("host memory failed"), "{}", e3.detail);
}

#[test]
fn keeps_budget_exceeded() {
    let (probe, size) = (rtx_3090_probe(22), size_output(18, 22));
    let name_only = InstanceKnobs {
        served_model_name: Some("custom-name".into()),
        ..Default::default()
    };
    // Engine-selected defaults cannot bypass an explicit budget.
    let defaults = InstanceKnobs {
        max_model_len: Some(32768),
        slots: Some(4),
        kv_cache_tokens: Some(65536),
        ..Default::default()
    };
    for (k, ov) in [
        (&InstanceKnobs::default(), None),
        (&name_only, None),
        (&defaults, Some(false)),
    ] {
        let e = admit(k, ov, 14, 2, &size, &probe).unwrap_err();
        assert_eq!(
            (e.reason, e.need_bytes),
            (InstanceReason::BudgetExceeded, Some(18 * GIB))
        );
    }
}

#[test]
fn knobs_forward_effort() {
    let knobs = InstanceKnobs {
        slots: Some(2),
        default_reasoning_effort: Some("high".to_string()),
        ..Default::default()
    };
    assert_eq!(
        knob_args(&knobs),
        ["--slots", "2", "--default-reasoning-effort", "high"]
    );
    assert!(knob_args(&InstanceKnobs::default()).is_empty());
}

#[test]
fn classifies_no_space() {
    let io_enospc = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::StorageFull));
    assert!(is_no_space_error(&io_enospc));

    let msg_enospc = anyhow::anyhow!(
        "tesserax size exited with status 1: No space left on device (os error 28)"
    );
    assert!(is_no_space_error(&msg_enospc));

    let other = anyhow::anyhow!("tesserax size exited with status 1: model does not fit");
    assert!(!is_no_space_error(&other));
}

#[test]
fn admission_room_follows_checks() {
    let (gpu, tight) = (rtx_3090_probe(22), rtx_3090_probe(12));
    let mut unknown = gpu.clone();
    unknown.device_free_bytes = None;
    let mut spark = rtx_3090_probe(0);
    spark.inventory.shares_host_memory = true;
    spark.inventory.device_memory_bytes = 128 * GIB;
    (spark.device_free_bytes, spark.host_available_bytes) = (Some(120 * GIB), 110 * GIB);
    let mut mac = spark.clone();
    mac.inventory.backend = "metal".into();
    (
        mac.inventory.device_memory_bytes,
        mac.inventory.host_memory_bytes,
    ) = (24 * GIB, 32 * GIB);
    mac.device_free_bytes = Some(4 * GIB);

    let room = |p, h, a| admission_room(p, h * GIB, a * GIB) / GIB;
    assert_eq!((room(&gpu, 0, 0), room(&gpu, 2, 0)), (22, 20));
    assert_eq!((room(&gpu, 0, 10), room(&gpu, 2, 10)), (14, 12));
    assert_eq!((room(&tight, 0, 10), room(&unknown, 0, 10)), (12, 14));
    assert_eq!((room(&spark, 2, 0), room(&spark, 2, 100)), (108, 26));
    assert_eq!((room(&mac, 2, 0), room(&mac, 2, 10)), (24, 14));

    let d = |p, a: u64, h: Option<u64>, b| {
        let mut c = kindling_local::local_state::LocalConfig::default();
        c.settings.headroom_bytes = h.map(|g| g * GIB);
        if a > 0 {
            let b_str = format!(
                "id='inst00000001'\nmodel_name='o'\nrecipe_toml=''\nbudget_bytes={}",
                a * GIB
            );
            c.instances.push(toml::from_str(&b_str).unwrap());
        }
        v2_daemon_room(p, &c, b).0.map(|v| v / GIB)
    };
    assert_eq!(d(&gpu, 0, None, None), None);
    assert_eq!(d(&gpu, 0, None, Some(64)), None);
    assert_eq!(d(&gpu, 0, None, Some(12)), Some(12));
    assert_eq!(d(&gpu, 0, Some(2), None), Some(20));
    assert_eq!(d(&gpu, 10, None, None), Some(14));
    assert_eq!(d(&tight, 10, None, None), Some(12));
    assert_eq!(d(&spark, 0, None, None), Some(108));
    assert_eq!(d(&mac, 0, None, None), None);
    assert_eq!(d(&mac, 10, None, None), Some(14));

    // Foreground caps budget at min(live_free, budget), keeping Metal explicit budget.
    let low_free = rtx_3090_probe(8);
    assert_eq!(v2_foreground_room(&low_free, Some(16)), Some(8 * GIB));
    assert_eq!(v2_foreground_room(&gpu, Some(12)), Some(12 * GIB));
    assert_eq!(v2_foreground_room(&gpu, None), None);
    assert_eq!(v2_foreground_room(&mac, Some(12)), Some(12 * GIB));
    assert_eq!(v2_foreground_room(&mac, Some(24)), None);

    // Auto-derived budgets add slack and reject zero need or room.
    assert!(budget_with_slack(0, Some(24 * GIB)).is_err());
    let padded = budget_with_slack(10 * GIB, Some(24 * GIB)).unwrap();
    assert!(padded > 10 * GIB && padded <= 11 * GIB);
    assert_eq!(
        budget_with_slack(24 * GIB, Some(24 * GIB)).unwrap(),
        24 * GIB
    );
    assert!(budget_with_slack(2 * GIB, Some(0)).is_err());

    // Explicitly reported host.available == 0 still blocks discrete-GPU PLE admission.
    let mut zero_host = size_output(14, 22);
    zero_host.ple = 4 * GIB;
    zero_host.host.available = Some(0);
    let err = admit(&InstanceKnobs::default(), None, 14, 2, &zero_host, &gpu).unwrap_err();
    assert_eq!(err.reason, InstanceReason::NoFit);
    assert!(err.detail.contains("host memory failed"));
}

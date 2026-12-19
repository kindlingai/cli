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
        fits: need_gib <= free_gib,
        headroom: 0,
        device: TesseraxSizeDevice {
            backend: "cuda".to_string(),
            total: 24 * GIB,
            free: Some(free_gib * GIB),
        },
        host: TesseraxSizeHost {
            total: 64 * GIB,
            available: 48 * GIB,
        },
    }
}

#[test]
fn raised_need_fits() {
    let probe = rtx_3090_probe(22);
    let size = size_output(18, 22);
    let knobs = InstanceKnobs {
        max_model_len: Some(32768),
        slots: None,
        served_model_name: None,
        kv_cache_tokens: None,
        default_reasoning_effort: None,
    };
    // Need 18 over budget 14 still fits 24 total.
    let res = evaluate_size_admission(&knobs, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe);
    assert_eq!(res, Ok(Some(18 * GIB)));

    // Also works when slots or kv_cache_tokens is overridden.
    let knobs_slots = InstanceKnobs {
        slots: Some(4),
        ..Default::default()
    };
    assert_eq!(
        evaluate_size_admission(&knobs_slots, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe),
        Ok(Some(18 * GIB))
    );
    let knobs_kv = InstanceKnobs {
        kv_cache_tokens: Some(65536),
        ..Default::default()
    };
    assert_eq!(
        evaluate_size_admission(&knobs_kv, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe),
        Ok(Some(18 * GIB))
    );
}

#[test]
fn raised_need_rejected() {
    let probe = rtx_3090_probe(23);
    let knobs = InstanceKnobs {
        max_model_len: Some(65536),
        ..Default::default()
    };

    // Exceeds total capacity (23 + 2 > 24): NoFit.
    let size_too_big = size_output(23, 23);
    let err = evaluate_size_admission(
        &knobs,
        14 * GIB,
        0,
        2 * GIB,
        24 * GIB,
        &size_too_big,
        &probe,
    )
    .unwrap_err();
    assert_eq!(err.reason, InstanceReason::NoFit);
    assert_eq!(err.need_bytes, Some(23 * GIB));

    // Fits total but exceeds live free (19 GiB): NoFit.
    let probe_low_free = rtx_3090_probe(19);
    let size_18 = size_output(18, 19);
    let err2 = evaluate_size_admission(
        &knobs,
        14 * GIB,
        0,
        2 * GIB,
        24 * GIB,
        &size_18,
        &probe_low_free,
    )
    .unwrap_err();
    assert_eq!(err2.reason, InstanceReason::NoFit);
    assert_eq!(err2.need_bytes, Some(18 * GIB));
}

#[test]
fn keeps_budget_exceeded() {
    let probe = rtx_3090_probe(22);
    let size = size_output(18, 22);

    // No knobs at all -> BudgetExceeded.
    let err = evaluate_size_admission(
        &InstanceKnobs::default(),
        14 * GIB,
        0,
        2 * GIB,
        24 * GIB,
        &size,
        &probe,
    )
    .unwrap_err();
    assert_eq!(err.reason, InstanceReason::BudgetExceeded);
    assert_eq!(err.need_bytes, Some(18 * GIB));

    // Only served_model_name (non-numeric) -> still BudgetExceeded.
    let name_only = InstanceKnobs {
        served_model_name: Some("custom-name".to_string()),
        ..Default::default()
    };
    let err2 = evaluate_size_admission(&name_only, 14 * GIB, 0, 2 * GIB, 24 * GIB, &size, &probe)
        .unwrap_err();
    assert_eq!(err2.reason, InstanceReason::BudgetExceeded);
    assert_eq!(err2.need_bytes, Some(18 * GIB));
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
fn classifies_no_space_errors() {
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
    // Unified CUDA: lower of device and host free, less headroom.
    let mut spark = rtx_3090_probe(0);
    spark.inventory.shares_host_memory = true;
    spark.inventory.device_memory_bytes = 128 * GIB;
    spark.device_free_bytes = Some(120 * GIB);
    spark.host_available_bytes = 110 * GIB;
    assert_eq!(admission_room(&spark, 2 * GIB, 0), 108 * GIB);
    assert_eq!(admission_room(&spark, 2 * GIB, 100 * GIB), 26 * GIB);
    // Metal: the OS reserve covers headroom; active budgets still count.
    let mut mac = spark.clone();
    mac.inventory.backend = "metal".into();
    mac.inventory.device_memory_bytes = 24 * GIB;
    mac.inventory.host_memory_bytes = 32 * GIB;
    mac.device_free_bytes = Some(4 * GIB);
    assert_eq!(admission_room(&mac, 2 * GIB, 0), 24 * GIB);
    assert_eq!(admission_room(&mac, 2 * GIB, 10 * GIB), 14 * GIB);
}

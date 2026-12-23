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
fn free_memory_beside_models() {
    let gpu = rtx_3090_probe(22);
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

    let free = |p, declared, starting| {
        let active = ActiveModels {
            declared_bytes: declared * GIB,
            starting,
        };
        free_beside(active, p) / GIB
    };
    // A running model already shows in live free memory.
    assert_eq!((free(&gpu, 20, false), free(&spark, 100, false)), (22, 110));
    // A loading one does not, so its declared need counts.
    assert_eq!((free(&gpu, 20, true), free(&spark, 100, true)), (4, 28));
    assert_eq!((free(&gpu, 1, true), free(&gpu, 30, true)), (22, 0));
    assert_eq!((free(&mac, 10, false), free(&mac, 10, true)), (14, 14));

    // Only `--budget-gb` caps a pick, at min(live free, budget).
    let low_free = rtx_3090_probe(8);
    assert_eq!(v2_room(&low_free, Some(16)), Some(8 * GIB));
    assert_eq!(v2_room(&gpu, Some(12)), Some(12 * GIB));
    assert_eq!(v2_room(&gpu, None), None);
    assert_eq!(v2_room(&mac, Some(12)), Some(12 * GIB));
    assert_eq!(v2_room(&mac, Some(24)), None);
}

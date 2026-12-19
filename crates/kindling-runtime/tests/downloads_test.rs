// Fake `tesserax` needs a shell wrapper: Unix only.
#![cfg(unix)]

use kindling_runtime::downloads::LocationState;
use kindling_runtime::guard::scan_weights_dir;
use kindling_testkit::downloads::{OTHER, REPO, REV, Rig, pin};
use std::collections::BTreeSet;
use std::fs;
use std::time::Duration;

#[tokio::test]
async fn unpin_keeps_files() {
    let rig = Rig::start("ready", &[("FAKE_FETCH_WRITE", "8192")]);
    // An empty inventory is still an inventory, never "unsupported".
    let inv = rig.mgr.inventory().await;
    assert!(!inv.seed && inv.entries.is_empty());

    rig.mgr
        .apply(Some(&[pin("abc123def456", REV, false)]), BTreeSet::new());
    rig.wait_state(REV, LocationState::Ready).await;

    let inv = rig.mgr.inventory().await;
    assert_eq!(inv.applied_ids, vec!["abc123def456"]);
    let loc = &inv.entries[0].locations[0];
    assert_eq!((loc.bytes_done, loc.bytes_total), (8192, 8192));
    assert!(!inv.entries[0].external && !inv.entries[0].in_use);
    assert!(rig.rev_dir(REV).join(".complete").is_file());
    assert!(!rig.rev_dir(REV).join("model.safetensors.part").exists());
    // Launches and weights listing share this cache.
    assert_eq!(scan_weights_dir(&rig.paths).get(REPO), Some(&8192));

    rig.mgr.apply(Some(&[]), BTreeSet::new());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        rig.rev_dir(REV).join(".complete").is_file(),
        "unpin keeps files"
    );
    rig.wait_state(REV, LocationState::Ready).await;
    assert!(rig.mgr.inventory().await.applied_ids.is_empty());
    rig.finish().await;
}

#[tokio::test]
async fn removal_waits_idle() {
    let rig = Rig::start("remove", &[]);
    for rev in [REV, OTHER] {
        fs::create_dir_all(rig.rev_dir(rev)).unwrap();
        fs::write(rig.rev_dir(rev).join("model.safetensors"), b"x").unwrap();
        fs::write(rig.rev_dir(rev).join(".complete"), b"").unwrap();
    }
    let in_use: BTreeSet<_> = [(REPO.to_string(), REV.to_string())].into();
    rig.mgr
        .apply(Some(&[pin("rmrmrmrm0001", REV, true)]), in_use);
    rig.wait_state(REV, LocationState::Blocked).await;
    let (_, removal_id, _) = rig.location(REV).await.unwrap();
    assert_eq!(removal_id.as_deref(), Some("rmrmrmrm0001"));
    assert!(rig.rev_dir(REV).exists());

    rig.mgr.set_in_use(BTreeSet::new());
    rig.wait_state(REV, LocationState::Removed).await;
    assert!(!rig.rev_dir(REV).exists());
    assert!(rig.rev_dir(OTHER).join(".complete").exists());

    // A copy that was never there still acknowledges the removal.
    rig.mgr.apply(
        Some(&[
            pin("rmrmrmrm0001", REV, true),
            pin("rmrmrmrm0002", "1".repeat(40).as_str(), true),
        ]),
        BTreeSet::new(),
    );
    let mut acks = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let inv = rig.mgr.inventory().await;
            acks = inv
                .entries
                .iter()
                .flat_map(|e| &e.locations)
                .filter(|l| l.state == LocationState::Removed)
                .filter_map(|l| l.removal_id.clone())
                .collect();
            if acks.len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing acknowledgements: {acks:?}"));

    // Removing a revision another pin selects stays blocked.
    rig.mgr.apply(
        Some(&[
            pin("abc123def456", OTHER, false),
            pin("rmrmrmrm0003", OTHER, true),
        ]),
        BTreeSet::new(),
    );
    rig.wait_state(OTHER, LocationState::Blocked).await;
    assert!(rig.rev_dir(OTHER).exists());
    rig.finish().await;
}

#[tokio::test]
async fn failed_never_ready() {
    let rig = Rig::start(
        "fail",
        &[(
            "FAKE_FETCH_FAIL",
            "HTTP 401 Unauthorized /private/place hf_canary_token",
        )],
    );
    fs::write(rig.paths.hf_token_file(), "hf_canary_token").unwrap();
    rig.mgr
        .apply(Some(&[pin("abc123def456", REV, false)]), BTreeSet::new());
    rig.wait_state(REV, LocationState::Error).await;

    let inv = rig.mgr.inventory().await;
    let json = serde_json::to_string(&inv).unwrap();
    assert!(json.contains("Hugging Face token required on this machine"));
    for secret in [
        "hf_canary_token",
        "/private/place",
        rig.dir.to_str().unwrap(),
    ] {
        assert!(!json.contains(secret), "inventory leaked {secret}");
    }
    assert!(!rig.rev_dir(REV).join(".complete").exists());
    rig.finish().await;
}

#[tokio::test]
async fn unpin_cancels_download() {
    let rig = Rig::start(
        "cancel",
        &[
            ("FAKE_FETCH_WRITE", "4096"),
            ("FAKE_FETCH_DELAY_MS", "60000"),
        ],
    );
    rig.mgr
        .apply(Some(&[pin("abc123def456", REV, false)]), BTreeSet::new());
    rig.wait_state(REV, LocationState::Downloading).await;
    rig.mgr.apply(Some(&[]), BTreeSet::new());
    tokio::time::timeout(Duration::from_secs(20), async {
        while rig.location(REV).await.is_some() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("download kept running after unpin"));
    assert!(!rig.rev_dir(REV).join(".complete").exists());
    rig.finish().await;
}

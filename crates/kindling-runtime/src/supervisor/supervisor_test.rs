use super::*;
use serde_json::json;

fn shown(body: Value) -> Option<(u64, u64, LoadPhase)> {
    load_progress(&body).map(|p| (p.done, p.total, p.phase.unwrap()))
}

#[test]
fn deepest_total_wins() {
    let body = json!({"progress": [
        {"id": 1, "parent": null, "name": "load m", "done": 0, "total": null},
        {"id": 2, "parent": 1, "name": "weights", "done": 40, "total": 100},
        {"id": 3, "parent": 2, "name": "read", "done": 9_000_000, "total": null},
    ]});
    assert_eq!(shown(body), Some((40, 100, LoadPhase::Reading)));

    let body = json!({"progress": [
        {"id": 1, "parent": null, "name": "load m", "done": 0, "total": null},
        {"id": 2, "parent": 1, "name": "warm plans", "done": 3, "total": 20},
        {"id": 3, "parent": 2, "name": "warm decode 1", "done": 0, "total": null},
        {"id": 4, "parent": 3, "name": "compiling kernels", "done": 5, "total": 8},
    ]});
    assert_eq!(shown(body), Some((5, 8, LoadPhase::Compiling)));
}

#[test]
fn unknown_total_zero() {
    let body = json!({"progress": [
        {"id": 1, "parent": null, "name": "load m", "done": 0, "total": null},
        {"id": 2, "parent": 1, "name": "compile", "done": 7, "total": 0},
    ]});
    assert_eq!(shown(body), Some((7, 0, LoadPhase::Compiling)));
    let body = json!({"progress": [{"id": 9, "parent": null, "name": "load thread-7b", "done": 1, "total": null}]});
    assert_eq!(shown(body), Some((1, 0, LoadPhase::Loading)));
}

#[test]
fn skips_bad_entries() {
    let body = json!({"progress": [
        {"id": "x", "name": "warm plans", "done": 1, "total": 2},
        {"id": 1, "parent": 77, "name": "warm plans", "done": 50, "total": 10},
        {"id": 2, "parent": 3, "name": "read", "done": 1},
        {"id": 3, "parent": 2, "name": "read", "done": 1},
    ]});
    assert_eq!(shown(body), Some((10, 10, LoadPhase::Warming)));
    let cycle = json!({"progress": [
        {"id": 2, "parent": 3, "name": "read", "done": 1},
        {"id": 3, "parent": 2, "name": "read", "done": 2},
    ]});
    assert_eq!(shown(cycle), Some((1, 0, LoadPhase::Reading)));
    for body in [
        json!({}),
        json!({"progress": {}}),
        json!({"progress": []}),
        json!([]),
    ] {
        assert_eq!(load_progress(&body), None);
    }
}

#[test]
fn counts_are_safe() {
    let body = json!({"progress": [{"id": 1, "name": "x", "done": u64::MAX, "total": u64::MAX}]});
    assert_eq!(
        shown(body),
        Some(((1 << 53) - 1, (1 << 53) - 1, LoadPhase::Loading))
    );
}

#[tokio::test]
async fn stop_cancels_preparation() {
    let (tx, mut rx) = watch::channel(None);
    let pending = prepare_until_stop(&mut rx, async {
        tx.send(Some(Duration::ZERO)).unwrap();
        std::future::pending::<()>().await
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        prepare_until_stop(&mut rx, async { panic!("started after stop") })
            .await
            .is_none()
    );
}

#[tokio::test]
async fn instance_command_memory_cap() {
    for wl in ["", "llm", "live"] {
        assert!(enforces_engine_memory(wl), "{wl:?}");
    }
    for wl in [
        "embed",
        "detect",
        "transcribe",
        "speech",
        "image",
        "decide",
        "diarize",
        "video",
    ] {
        assert!(!enforces_engine_memory(wl), "{wl:?}");
    }
    let paths = Paths::with_root(
        std::env::temp_dir().join("kindling-instance-cmd-mem"),
        crate::paths::InstallMode::User,
    );
    let capped = instance_command(
        Path::new("tesserax"),
        &paths,
        enforces_engine_memory("llm").then_some(8_000_000_000),
        None,
        P2pEnv::default(),
    )
    .await;
    assert_eq!(
        capped
            .as_std()
            .get_envs()
            .find(|(k, _)| *k == "TESSERA_MEMORY"),
        Some((
            std::ffi::OsStr::new("TESSERA_MEMORY"),
            Some(std::ffi::OsStr::new("8000000000"))
        ))
    );

    let uncapped = instance_command(
        Path::new("tesserax"),
        &paths,
        enforces_engine_memory("embed").then_some(8_000_000_000),
        None,
        P2pEnv::default(),
    )
    .await;
    assert_eq!(
        uncapped
            .as_std()
            .get_envs()
            .find(|(k, _)| *k == "TESSERA_MEMORY"),
        None
    );
}

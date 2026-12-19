use super::*;

pub(crate) use kindling_testkit::cluster::control::*;

pub async fn check_poke(sync_times: &Arc<Mutex<usize>>, poke_tx: &mpsc::Sender<String>) {
    // Poking "sync" must sync within 1s despite 10s interval.
    let before_count = *sync_times.lock().await;
    let (elapsed, ()) = kindling_testkit::timed(async {
        poke_tx.send("sync".to_string()).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if *sync_times.lock().await > before_count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected sync within 1 s of WS poke (interval_s=10)"));
    })
    .await;
    assert!(elapsed < Duration::from_secs(1));
}

pub async fn check_disconnect(
    revoked: &Arc<std::sync::atomic::AtomicBool>,
    poke_tx: &mpsc::Sender<String>,
    ws_disconnected: &Arc<tokio::sync::Notify>,
    sup: &Supervisor,
) {
    // A 401 machine_revoked poke disconnects WS and stops probing.
    revoked.store(true, Ordering::SeqCst);
    poke_tx.send("sync".to_string()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), ws_disconnected.notified())
        .await
        .expect("WS connection must close on 401 machine_revoked");
    assert!(
        sup.link_reports().await.is_none(),
        "net probe must stop on 401 machine_revoked"
    );
}

pub async fn wait_applied(reported: &Mutex<Vec<u64>>) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while reported.lock().await.last() != Some(&1) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("apply was never reported");
    let before_applied = reported.lock().await.iter().filter(|g| **g == 0).count();
    assert!(
        before_applied >= 3,
        "expected heartbeats during the 4 s apply, got {before_applied}"
    );
}

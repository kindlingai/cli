use kindling_core::metrics::{MetricsStore, bucket_start_for};
use kindling_testkit::workloads::{active_snapshot, concurrent_request, sealed_snapshot};

#[tokio::test]
async fn no_double_count() {
    let store = MetricsStore::new();
    let base_s: u64 = 1_700_001_000;
    let bucket0_s = bucket_start_for(base_s);
    active_snapshot(&store, bucket0_s).await;
    concurrent_request(&store, bucket0_s).await;
    sealed_snapshot(&store, bucket0_s).await;
}

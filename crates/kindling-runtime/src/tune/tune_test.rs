use super::*;

#[test]
fn validates_run_id() {
    assert!(is_valid_run_id("tr_abc123-XYZ"));
    assert!(!is_valid_run_id(""));
    assert!(!is_valid_run_id("../escape"));
    assert!(!is_valid_run_id("a/b"));

    assert_eq!(
        tune_ws_url("https://app.kindlingai.dev/", "/api/v1/agent/tune/tr_1/ws").as_deref(),
        Some("wss://app.kindlingai.dev/api/v1/agent/tune/tr_1/ws")
    );
    assert_eq!(
        tune_ws_url("http://127.0.0.1:8787", "/api/v1/agent/tune/tr_1/ws").as_deref(),
        Some("ws://127.0.0.1:8787/api/v1/agent/tune/tr_1/ws")
    );
    assert_eq!(
        tune_ws_url("https://app.kindlingai.dev", "//evil.com/ws"),
        None
    );
    assert_eq!(tune_ws_url("https://app.kindlingai.dev", "/api/../x"), None);
}

#[test]
fn collector_extracts_stats() {
    let mut c = TuneCollector::default();
    c.observe(
        "init",
        &json!({
            "chip": "sm_120a",
            "base_hash": "base123",
            "schema_hash": "schema456"
        }),
    );
    c.observe("parity", &json!({ "enabled": true }));
    c.observe(
        "trial",
        &json!({ "status": "spill", "knob": "gemm:bm", "value": 128, "evaluated": 1, "skipped": 0 }),
    );
    c.observe(
        "trial",
        &json!({ "status": "accepted", "stage": "shape", "regime_index": 0, "knob": "gemm:bm", "value": 64, "gain_pct": 8.5, "evaluated": 2, "skipped": 1 }),
    );
    c.observe(
        "done",
        &json!({
            "verdict": "proven",
            "scorecard": [{ "before": 100.0, "after": 108.5, "gain_pct": 8.5 }],
            "evaluated": 2,
            "skipped": 1,
            "overlay": { "lower": { "shape": [["gemm:bm", 64]] } }
        }),
    );

    assert_eq!(c.verdict.as_deref(), Some("proven"));
    assert_eq!(c.primary_gain_pct(), Some(8.5));
    assert_eq!(c.chip.as_deref(), Some("sm_120a"));
    assert_eq!(c.base_hash.as_deref(), Some("base123"));
    assert_eq!(c.schema_hash.as_deref(), Some("schema456"));
    assert_eq!(c.evaluated_trials, 2);
    assert_eq!(c.skipped_trials, 1);
    assert_eq!(
        c.guard_stats_value().unwrap()["spill_blocks"].as_u64(),
        Some(1)
    );
    assert_eq!(c.wins_value().unwrap().as_array().unwrap().len(), 1);
}

use super::*;
use clap::Parser;
use serde_json::json;

#[derive(Parser)]
struct TestBenchCli {
    #[command(flatten)]
    bench: BenchCliArgs,
}

#[test]
fn rejects_conflicting_targets() {
    // Neither target nor --url fails validation.
    let empty = TestBenchCli::try_parse_from(["bench"]).unwrap().bench;
    assert!(validate_args(&empty).is_err());

    // Both target and --url fails clap parsing.
    assert!(
        TestBenchCli::try_parse_from([
            "bench",
            "./recipe.toml",
            "--url",
            "http://127.0.0.1:8080/v1",
            "--model",
            "demo"
        ])
        .is_err()
    );

    // Endpoint mode without --model fails validation.
    let no_model = TestBenchCli::try_parse_from(["bench", "--url", "http://127.0.0.1:8080/v1"])
        .unwrap()
        .bench;
    assert!(validate_args(&no_model).is_err());

    // Endpoint mode with recipe-only flag fails validation.
    let bad_mix = TestBenchCli::try_parse_from([
        "bench",
        "--url",
        "http://127.0.0.1:8080/v1",
        "--model",
        "demo",
        "--slots",
        "4",
    ])
    .unwrap()
    .bench;
    assert!(validate_args(&bad_mix).is_err());

    // Valid endpoint mode normalizes trailing slash.
    let ok_ep = TestBenchCli::try_parse_from([
        "bench",
        "--url",
        "http://127.0.0.1:8080/v1/",
        "--model",
        "demo-model",
        "--lanes",
        "1,2,4",
        "--extra-body",
        r#"{"top_p":0.95}"#,
    ])
    .unwrap()
    .bench;
    match validate_args(&ok_ep).unwrap() {
        ValidatedTarget::Endpoint { base_url, model } => {
            assert_eq!(base_url, "http://127.0.0.1:8080/v1");
            assert_eq!(model, "demo-model");
        }
        _ => panic!("expected Endpoint mode"),
    }

    // Duplicate lane fails.
    let dup_lanes = TestBenchCli::try_parse_from([
        "bench",
        "--url",
        "http://127.0.0.1:8080/v1",
        "--model",
        "demo",
        "--lanes",
        "1,2,1",
    ])
    .unwrap()
    .bench;
    assert!(validate_args(&dup_lanes).is_err());

    // Non-object extra-body fails.
    let bad_extra = TestBenchCli::try_parse_from([
        "bench",
        "--url",
        "http://127.0.0.1:8080/v1",
        "--model",
        "demo",
        "--extra-body",
        "[1,2]",
    ])
    .unwrap()
    .bench;
    assert!(validate_args(&bad_extra).is_err());
}

#[test]
fn formats_realmark_args() {
    let parsed = TestBenchCli::try_parse_from([
        "bench",
        "--url",
        "http://127.0.0.1:8080/v1",
        "--model",
        "qwen3",
        "--api-key-env",
        "MY_API_KEY",
        "--probe",
        "--lanes",
        "1,2,4",
        "--tasks",
        "2",
        "--repeats",
        "1",
        "--warmup-tasks",
        "1",
        "--history-words",
        "0",
        "--context-window",
        "32768",
        "--max-server-context",
        "65536",
        "--extra-body",
        r#"{"temperature":0.2}"#,
        "--strict",
        "--timeout",
        "45",
        "--json",
        "--realmark-arg",
        "--seed",
        "--realmark-arg",
        "99",
    ])
    .unwrap()
    .bench;

    let argv = build_realmark_args(
        &parsed,
        "http://127.0.0.1:8080/v1",
        "qwen3",
        Path::new("/tmp/tel.json"),
        Path::new("/tmp/sum.json"),
        true,
    );
    assert_eq!(
        argv,
        vec![
            "--base-url",
            "http://127.0.0.1:8080/v1",
            "--model",
            "qwen3",
            "--output",
            "/tmp/tel.json",
            "--summary-output",
            "/tmp/sum.json",
            "--api-key-env",
            "MY_API_KEY",
            "--probe",
            "--lanes",
            "1",
            "2",
            "4",
            "--tasks",
            "2",
            "--repeats",
            "1",
            "--warmup-tasks",
            "1",
            "--history-words",
            "0",
            "--context-window",
            "32768",
            "--max-server-context",
            "65536",
            "--extra-body",
            r#"{"temperature":0.2}"#,
            "--strict",
            "--timeout",
            "45",
            "--ui",
            "plain",
            "--color",
            "never",
            "--quiet",
            "--seed",
            "99",
        ]
    );
}

#[test]
fn outcome_from_exit() {
    let ok_sum = json!({"schema": "ripal-summary-v1", "status": "ok", "suite_complete": true});
    assert_eq!(
        evaluate_bench_outcome(Some(0), None, Some(&ok_sum), None, None),
        ("ok".to_string(), None, 0)
    );

    let partial_sum = json!({
        "schema": "ripal-summary-v1",
        "status": "partial",
        "suite_complete": false,
        "termination_reason": "server overload"
    });
    let (st, err, code) = evaluate_bench_outcome(Some(2), None, Some(&partial_sum), None, None);
    assert_eq!(st, "partial");
    assert_eq!(code, 2);
    assert!(err.unwrap().contains("server overload"));

    // Non-zero exit even if summary claims ok -> failed, non-zero exit.
    let (st, _, code) = evaluate_bench_outcome(Some(1), None, Some(&ok_sum), None, None);
    assert_eq!(st, "failed");
    assert_eq!(code, 1);

    // Missing summary -> failed, non-zero exit.
    let (st, err, code) = evaluate_bench_outcome(Some(0), None, None, None, None);
    assert_eq!(st, "failed");
    assert_eq!(code, 1);
    assert!(err.unwrap().contains("summary JSON"));

    // Signal with partial summary -> partial + signal exit code.
    let (st, _, code) = evaluate_bench_outcome(
        None,
        Some(ShutdownSignal::Interrupt),
        Some(&partial_sum),
        None,
        None,
    );
    assert_eq!(st, "partial");
    assert_eq!(code, 130);
}

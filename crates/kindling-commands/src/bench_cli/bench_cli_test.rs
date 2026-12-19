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
    let url = "http://127.0.0.1:8080/v1";
    let parse = |s: &str| TestBenchCli::try_parse_from(s.split_whitespace());
    assert!(parse(&format!("bench ./recipe.toml --url {url} --model demo")).is_err());
    let base = format!("bench --url {url} --model demo");
    for case in [
        "bench".into(),
        format!("bench --url {url}"),
        format!("{base} --slots 4"),
        format!("{base} --lanes 1,2,1"),
        format!("{base} --extra-body [1,2]"),
    ] {
        assert!(
            validate_args(&parse(&case).unwrap().bench).is_err(),
            "{case}"
        );
    }
    let ok=parse(r#"bench --url http://127.0.0.1:8080/v1/ --model demo-model --lanes 1,2,4 --extra-body {"top_p":0.95}"#).unwrap();
    let ValidatedTarget::Endpoint { base_url, model } = validate_args(&ok.bench).unwrap() else {
        panic!("expected endpoint")
    };
    assert_eq!(base_url, url);
    assert_eq!(model, "demo-model");
}
#[test]
fn formats_realmark_args() {
    const BENCH_INPUT: &str = r#"bench --url http://127.0.0.1:8080/v1 --model qwen3 --api-key-env MY_API_KEY
 --probe --lanes 1,2,4 --tasks 2 --repeats 1 --warmup-tasks 1 --history-words 0 --context-window 32768
 --max-server-context 65536 --extra-body {"temperature":0.2} --strict --timeout 45 --json --realmark-arg --seed --realmark-arg 99"#;

    const BENCH_OUTPUT: &str = r#"--base-url http://127.0.0.1:8080/v1 --model qwen3 --output /tmp/tel.json --summary-output /tmp/sum.json
 --api-key-env MY_API_KEY --probe --lanes 1 2 4 --tasks 2 --repeats 1 --warmup-tasks 1 --history-words 0 --context-window 32768
 --max-server-context 65536 --extra-body {"temperature":0.2} --strict --timeout 45 --ui plain --color never --quiet --seed 99"#;

    let parsed = TestBenchCli::try_parse_from(BENCH_INPUT.split_whitespace())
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
    assert_eq!(argv, BENCH_OUTPUT.split_whitespace().collect::<Vec<_>>());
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
    let (st, _, code) = evaluate_bench_outcome(Some(1), None, Some(&ok_sum), None, None);
    assert_eq!(st, "failed");
    assert_eq!(code, 1);
    let (st, err, code) = evaluate_bench_outcome(Some(0), None, None, None, None);
    assert_eq!(st, "failed");
    assert_eq!(code, 1);
    assert!(err.unwrap().contains("summary JSON"));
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

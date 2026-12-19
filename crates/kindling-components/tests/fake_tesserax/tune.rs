use super::*;

pub(super) async fn cmd_tune(recipe_dir: Option<&std::path::Path>, args: &[String]) {
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    let mut output_path: Option<PathBuf> = None;
    let mut events_jsonl = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--events-jsonl" => {
                events_jsonl = true;
                i += 1;
            }
            "--output" if i + 1 < args.len() => {
                output_path = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--arg" | "--regime" | "--stages" | "--max-trials" | "--max-model-len" | "--slots"
            | "--kv-cache-tokens"
                if i + 1 < args.len() =>
            {
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }

    if let Some(log) = std::env::var_os("FAKE_TUNE_LOG")
        && let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(log)
    {
        let _ = writeln!(f, "{}", args.join(" "));
    }

    let now_ms = || -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    };
    let emit = |kind: &str, data: serde_json::Value| {
        if events_jsonl {
            let line = json!({
                "type": "event",
                "kind": kind,
                "ts_ms": now_ms(),
                "data": data,
            });
            let mut out = std::io::stdout().lock();
            let _ = writeln!(out, "{line}");
            let _ = out.flush();
        }
    };

    let mode = std::env::var("FAKE_TUNE_MODE").unwrap_or_else(|_| "proven".to_string());
    let delay_ms: u64 = std::env::var("FAKE_TUNE_DELAY_MS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(20);
    let model_name = recipe_dir
        .and_then(read_recipe_model_name)
        .unwrap_or_else(|| "fake-model".to_string());

    #[cfg(unix)]
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut sleep_or_cancel = async |ms: u64| -> bool {
        if ms == 0 {
            return false;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(ms)) => false,
            _ = async {
                #[cfg(unix)]
                if let Some(ref mut sig) = sigterm {
                    sig.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
                #[cfg(not(unix))]
                let _ = tokio::signal::ctrl_c().await;
            } => true,
        }
    };

    emit(
        "init",
        json!({
            "model": model_name,
            "device": "Fake GPU 128GB",
            "backend": "cuda",
            "chip": "sm_121",
            "vram_bytes": 128u64 * (1u64 << 30),
            "tesserax_version": kindling_components::tesserax_version(),
            "base_hash": "basehash123",
            "schema_hash": "schemahash456",
            "ranked": false,
            "output": output_path.as_ref().map(|p| p.display().to_string()),
            "regimes": [
                { "target": "decode", "streams": 1, "prompt_tokens": 128, "tokens": 32 }
            ],
            "stages": ["rules", "launch", "shape"],
        }),
    );

    if mode == "fail" {
        eprintln!("fake tune simulated failure");
        std::process::exit(1);
    }

    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 0,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }

    emit(
        "phase",
        json!({ "name": "baseline", "detail": "Measuring starting speeds" }),
    );
    emit(
        "baseline",
        json!({
            "drafted": false,
            "regimes": [{ "score": 100.0, "spills": 0, "unit": "tok/s" }],
        }),
    );
    emit("parity", json!({ "enabled": true }));
    emit(
        "stage_start",
        json!({ "stage": "shape", "index": 0, "regime_index": 0 }),
    );

    if mode == "slow" {
        for step in 1..=200u64 {
            emit(
                "trying",
                json!({
                    "stage": "shape",
                    "regime_index": 0,
                    "knob": "gemm_q4:bm",
                    "value": 64,
                    "evaluated": step - 1,
                    "skipped": 0,
                }),
            );
            if sleep_or_cancel(delay_ms.max(25)).await {
                emit(
                    "cancelled",
                    json!({
                        "evaluated": step - 1,
                        "skipped": 0,
                        "verdict": "cancelled",
                        "final_verdict": "cancelled",
                    }),
                );
                std::process::exit(130);
            }
        }
    }

    emit(
        "trying",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 128,
            "evaluated": 0,
            "skipped": 0,
        }),
    );
    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 0,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }
    emit(
        "trial",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 128,
            "status": "spill",
            "gain_pct": 0.0,
            "evaluated": 1,
            "skipped": 0,
        }),
    );

    if mode == "unchanged" {
        emit(
            "stage_done",
            json!({ "stage": "shape", "index": 0, "kept": 0, "evaluated": 1, "skipped": 0 }),
        );
        emit(
            "done",
            json!({
                "verdict": "unchanged",
                "final_verdict": "unchanged",
                "primary_gain_pct": 0.0,
                "scorecard": [{
                    "label": "C1 decode",
                    "before": 100.0,
                    "after": 100.0,
                    "gain_pct": 0.0,
                    "spills_before": 0,
                    "spills_after": 0,
                    "unit": "tok/s",
                }],
                "wins": [],
                "pending": [],
                "guards": {
                    "parity_enabled": true,
                    "spill_blocks": 1,
                    "parity_blocks": 0,
                    "regression_blocks": 0,
                },
                "evaluated": 1,
                "skipped": 0,
                "base_hash": "basehash123",
                "schema_hash": "schemahash456",
                "chip": "sm_121",
                "backend": "cuda",
                "saved": null,
                "saved_text": null,
                "overlay": null,
            }),
        );
        return;
    }

    emit(
        "trying",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 64,
            "evaluated": 1,
            "skipped": 0,
        }),
    );
    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 1,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }
    emit(
        "trial",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 64,
            "status": "accepted",
            "gain_pct": 12.5,
            "scores": [112.5],
            "evaluated": 2,
            "skipped": 0,
        }),
    );
    emit(
        "stage_done",
        json!({ "stage": "shape", "index": 0, "kept": 1, "evaluated": 2, "skipped": 0 }),
    );
    emit(
        "phase",
        json!({ "name": "final", "detail": "Verifying final speedup" }),
    );
    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 2,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }

    let overlay_toml = "[lower]\nshape = [\n  [\"gemm_q4:bm\", 64],\n]\n";
    if let Some(ref out_path) = output_path {
        if let Some(parent) = out_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let tmp = out_path.with_extension("toml.part");
        fs::write(&tmp, overlay_toml).expect("write overlay part");
        fs::rename(&tmp, out_path).expect("rename overlay");
    }

    emit(
        "done",
        json!({
            "verdict": "proven",
            "final_verdict": "proven",
            "primary_gain_pct": 12.5,
            "scorecard": [{
                "label": "C1 decode",
                "before": 100.0,
                "after": 112.5,
                "gain_pct": 12.5,
                "spills_before": 0,
                "spills_after": 0,
                "unit": "tok/s",
            }],
            "wins": [{
                "regime": "C1",
                "knob": "gemm_q4:bm",
                "value": 64,
                "gain_pct": 12.5,
            }],
            "pending": [],
            "guards": {
                "parity_enabled": true,
                "spill_blocks": 1,
                "parity_blocks": 0,
                "regression_blocks": 0,
            },
            "evaluated": 2,
            "skipped": 0,
            "base_hash": "basehash123",
            "schema_hash": "schemahash456",
            "chip": "sm_121",
            "backend": "cuda",
            "saved": output_path.as_ref().map(|p| p.display().to_string()),
            "saved_text": overlay_toml,
            "overlay": {
                "lower": {
                    "shape": [["gemm_q4:bm", 64]]
                }
            },
        }),
    );
}

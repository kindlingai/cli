#![cfg(unix)]

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use ed25519_dalek::{Signer, SigningKey};
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::components::{
    COMPONENT_REALMARK, ComponentAsset, ComponentChannelPointer, ComponentManifest,
    ensure_with_config, read_component_current_version, verify_components,
};
use kindling::paths::{InstallMode, Paths};
use kindling::update::ReleaseKeyring;
use reqwest::Client;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

static COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-bench-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn kindling_bin() -> &'static str {
    env!("CARGO_BIN_EXE_kindling")
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN
        .get_or_init(|| {
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "test",
                "--offline",
                "--no-run",
                "--test",
                "fake_tesserax",
                "--message-format=json",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"));
            if cfg!(not(debug_assertions)) {
                cmd.arg("--release");
            }
            let output = cmd.output().expect("locate fake_tesserax");
            assert!(
                output.status.success(),
                "building fake_tesserax failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let Ok(val) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
                    && val
                        .get("target")
                        .and_then(|t| t.get("name"))
                        .and_then(|v| v.as_str())
                        == Some("fake_tesserax")
                    && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
                {
                    return PathBuf::from(exe);
                }
            }
            panic!("fake_tesserax executable not found");
        })
        .clone()
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn write_recipe_file(dir: &Path, name: &str) -> (PathBuf, String) {
    let toml = format!(
        r#"name = "{name}"
about = "Integration test recipe for {name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
max_model_len = 8192
slots = 2
"#
    );
    let path = dir.join("recipe.toml");
    fs::write(&path, toml.as_bytes()).expect("write recipe.toml");
    (path, toml)
}

fn write_mock_realmark(dir: &Path) -> PathBuf {
    let script = dir.join("mock_ripal.py");
    let body = r#"#!/usr/bin/env python3
import argparse
import json
import os
import pathlib
import sys
import urllib.request

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--summary-output", type=pathlib.Path, required=True)
    parser.add_argument("--api-key-env", default="OPENAI_API_KEY")
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--probe-only", action="store_true")
    parser.add_argument("--lanes", nargs="+", type=int, default=[1, 2, 4])
    parser.add_argument("--tasks", type=int, default=None)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--warmup-tasks", type=int, default=2)
    parser.add_argument("--history-words", type=int, default=0)
    parser.add_argument("--context-window", type=int, default=None)
    parser.add_argument("--max-server-context", type=int, default=None)
    parser.add_argument("--extra-body", default=None)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--ui", default="auto")
    parser.add_argument("--color", default="auto")
    parser.add_argument("--quiet", action="store_true")
    args, unknown = parser.parse_known_args()

    # Deliberately print noisy output on stdout to verify `kindling bench --json`
    # routes child stdout to stderr and keeps kindling stdout strictly valid JSON.
    print("mock-realmark noisy stdout line")

    # Query the target endpoint if MOCK_SKIP_HTTP is not set.
    server_pid = None
    observed_model = None
    if os.environ.get("MOCK_SKIP_HTTP") != "1":
        url = args.base_url.rstrip("/") + "/models"
        with urllib.request.urlopen(url, timeout=5) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            if payload.get("data"):
                observed_model = payload["data"][0].get("id")
        # Also poke /v1/embeddings so fake_tesserax attaches x-fake-pid header.
        req = urllib.request.Request(
            args.base_url.rstrip("/") + "/embeddings",
            data=json.dumps({"model": args.model, "input": "hi"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            server_pid = resp.headers.get("x-fake-pid")
        pid_file = os.environ.get("MOCK_RECORD_SERVER_PID_FILE")
        if pid_file and server_pid:
            pathlib.Path(pid_file).write_text(str(server_pid), encoding="utf-8")

    # Write raw telemetry and rendered card beside it.
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps({"schema": "ripal-telemetry-v1", "model": args.model, "lanes": args.lanes}) + "\n",
        encoding="utf-8",
    )
    card_path = args.output.with_suffix(".card.txt")
    card_path.write_text(f"REALMARK CARD for {args.model}\n", encoding="utf-8")

    status = os.environ.get("MOCK_STATUS", "ok")
    exit_code = int(os.environ.get("MOCK_EXIT_CODE", "0"))
    term_reason = os.environ.get("MOCK_TERM_REASON")
    mode = "probe_only" if args.probe_only else "benchmark"

    summary = {
        "schema": "ripal-summary-v1",
        "benchmark_version": "ripal-v19",
        "mode": mode,
        "status": status,
        "model": args.model,
        "observed_model": observed_model,
        "base_url": args.base_url,
        "model_context": {"limit": 8192, "source": "mock"},
        "sampling": {"temperature": None, "forced_tool_choice": False},
        "requested_lanes": args.lanes,
        "suite_complete": status == "ok",
        "terminated": status != "ok",
        "interrupted": False,
        "termination_kind": "overload" if status == "partial" else None,
        "termination_reason": term_reason,
        "context_error": None,
        "geometric_mean_score": 842.5 if status == "ok" else None,
        "scores": {str(l): 842.5 for l in args.lanes} if status == "ok" else {"1": 700.0},
        "unmeasured_lanes": [] if status == "ok" else [2],
        "skipped_levels": {},
        "stopped_profiles": {},
        "summaries": {str(args.lanes[0]): {"score": 842.5, "valid": True}},
        "probe": {"api_checks": {"ok": True}} if (args.probe or args.probe_only) else None,
        "artifacts": {
            "telemetry_path": str(args.output),
            "card_path": str(card_path),
            "probe_path": None,
        },
        "echo_argv": {
            "ui": args.ui,
            "color": args.color,
            "quiet": args.quiet,
            "api_key_env": args.api_key_env,
            "tasks": args.tasks,
            "unknown": unknown,
        },
    }
    args.summary_output.parent.mkdir(parents=True, exist_ok=True)
    args.summary_output.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return exit_code

if __name__ == "__main__":
    raise SystemExit(main())
"#;
    fs::write(&script, body).expect("write mock_ripal.py");
    let mut perms = fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script, perms).unwrap();
    script
}

fn is_pid_alive(pid: i32) -> bool {
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
}

#[tokio::test]
async fn signed_realmark_component_install_and_verify_with_any_asset_key() {
    let root = temp_dir("signed-realmark");
    let paths = Paths::with_root(root.join("state"), InstallMode::User);
    paths.ensure_layout().unwrap();

    let key = SigningKey::from_bytes(&[77u8; 32]);
    let pubkey = ReleaseKeyring::from_ed25519(key.verifying_key().to_bytes());
    let script_payload = b"#!/usr/bin/env python3\nprint('signed-realmark')\n";

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());

    let mut assets = BTreeMap::new();
    assets.insert(
        "any".to_string(),
        ComponentAsset {
            url: format!("{base_url}/dl/components/realmark/v19/any/ripal.py"),
            sha256: sha256_hex(script_payload),
            bin: "ripal.py".to_string(),
            format: None,
            files: None,
            file_sha256s: None,
        },
    );
    let manifest = ComponentManifest {
        name: COMPONENT_REALMARK.to_string(),
        version: "v19".to_string(),
        assets,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
    let manifest_sig = format!(
        "{}\n",
        STANDARD.encode(key.sign(&manifest_bytes).to_bytes())
    );

    let ptr_bytes = serde_json::to_vec(&ComponentChannelPointer {
        name: COMPONENT_REALMARK.to_string(),
        version: "v19".to_string(),
    })
    .unwrap();
    let ptr_sig = format!("{}\n", STANDARD.encode(key.sign(&ptr_bytes).to_bytes()));

    let mut routes = BTreeMap::new();
    routes.insert("/dl/components/realmark/stable.json".to_string(), ptr_bytes);
    routes.insert(
        "/dl/components/realmark/stable.json.sig".to_string(),
        ptr_sig.into_bytes(),
    );
    routes.insert(
        "/dl/components/realmark/v19/manifest.json".to_string(),
        manifest_bytes,
    );
    routes.insert(
        "/dl/components/realmark/v19/manifest.json.sig".to_string(),
        manifest_sig.into_bytes(),
    );
    routes.insert(
        "/dl/components/realmark/v19/any/ripal.py".to_string(),
        script_payload.to_vec(),
    );
    let routes = Arc::new(routes);

    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let routes = Arc::clone(&routes);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let routes = Arc::clone(&routes);
                    async move {
                        let resp = match routes.get(req.uri().path()) {
                            Some(body) => Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(body.clone())))
                                .unwrap(),
                            None => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::from_static(b"not found")))
                                .unwrap(),
                        };
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let client = Client::builder().no_proxy().build().unwrap();
    let installed_path = ensure_with_config(
        &client,
        &base_url,
        &paths,
        COMPONENT_REALMARK,
        "latest",
        "cuda",
        "linux-x64",
        &pubkey,
    )
    .await
    .expect("ensure realmark with any key");

    assert!(installed_path.is_file());
    assert_eq!(installed_path.file_name().unwrap(), "ripal.py");
    assert_eq!(
        fs::metadata(&installed_path).unwrap().permissions().mode() & 0o777,
        0o755
    );
    assert_eq!(
        read_component_current_version(&paths, COMPONENT_REALMARK).as_deref(),
        Some("v19")
    );

    let checks = verify_components(&paths, &pubkey);
    assert_eq!(checks.len(), 1);
    assert!(checks[0].ok, "verify failed: {:?}", checks[0]);

    server.abort();
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn bench_recipe_mode_emits_strict_json_writes_artifacts_and_cleans_up_tesserax() {
    let root = temp_dir("recipe-mode");
    let state_dir = root.join("state");
    let (recipe_path, recipe_toml) = write_recipe_file(&root, "bench-demo");
    let mock_realmark = write_mock_realmark(&root);
    let out_path = root.join("result.json");
    let telemetry_out = root.join("artifacts/telemetry.json");
    let card_out = root.join("artifacts/card.txt");
    let pid_file = root.join("tesserax.pid");

    let output = Command::new(kindling_bin())
        .env("MOCK_RECORD_SERVER_PID_FILE", &pid_file)
        .args([
            "bench",
            recipe_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--tesserax",
            fake_tesserax_bin().to_str().unwrap(),
            "--realmark",
            mock_realmark.to_str().unwrap(),
            "--lanes",
            "1,2",
            "--tasks",
            "2",
            "--warmup-tasks",
            "1",
            "--history-words",
            "0",
            "--slots",
            "4",
            "--json",
            "--out",
            out_path.to_str().unwrap(),
            "--telemetry-out",
            telemetry_out.to_str().unwrap(),
            "--card-out",
            card_out.to_str().unwrap(),
        ])
        .output()
        .expect("run kindling bench recipe mode");

    assert!(
        output.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    // Stdout must parse as one strict kindling-bench-v1 JSON object (no leaked noisy lines).
    let parsed: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout was not strict JSON: {e}\nstdout:\n{}",
            String::from_utf8_lossy(&output.stdout)
        )
    });
    assert_eq!(parsed["schema"], "kindling-bench-v1");
    assert_eq!(parsed["status"], "ok");
    assert!(parsed["started_at"].as_str().unwrap().ends_with('Z'));
    assert!(parsed["duration_s"].as_f64().unwrap() >= 0.0);

    // Environment fields.
    assert_eq!(
        parsed["environment"]["kindling_version"],
        kindling::DAEMON_VERSION
    );
    assert!(parsed["environment"]["tesserax_version"].is_string());
    assert_eq!(parsed["environment"]["realmark_version"], "ripal-v19");
    assert_eq!(parsed["environment"]["machine"]["backend"], "cuda");
    assert_eq!(parsed["environment"]["machine"]["device"], "Fake GPU 128GB");

    // Target fields.
    assert_eq!(parsed["target"]["mode"], "recipe");
    assert_eq!(
        parsed["target"]["recipe_sha256"],
        sha256_hex(recipe_toml.as_bytes())
    );
    assert_eq!(parsed["target"]["model"], "bench-demo");
    assert_eq!(parsed["target"]["knobs"]["slots"], 4);
    let base_url = parsed["target"]["base_url"].as_str().unwrap();
    assert!(
        base_url.starts_with("http://127.0.0.1:") && base_url.ends_with("/v1"),
        "unexpected base_url: {base_url}"
    );

    // Embedded Realmark summary & JSON mode flags.
    assert_eq!(parsed["realmark"]["schema"], "ripal-summary-v1");
    assert_eq!(parsed["realmark"]["status"], "ok");
    assert_eq!(parsed["realmark"]["observed_model"], "bench-demo");
    assert_eq!(
        parsed["realmark"]["requested_lanes"],
        serde_json::json!([1, 2])
    );
    assert_eq!(parsed["realmark"]["echo_argv"]["ui"], "plain");
    assert_eq!(parsed["realmark"]["echo_argv"]["color"], "never");
    assert_eq!(parsed["realmark"]["echo_argv"]["quiet"], true);

    // Artifacts persisted and match `--out`.
    assert!(out_path.is_file());
    let file_json: Value =
        serde_json::from_str(&fs::read_to_string(&out_path).unwrap()).expect("valid --out JSON");
    assert_eq!(file_json, parsed);

    assert!(telemetry_out.is_file());
    assert!(card_out.is_file());
    assert!(
        fs::read_to_string(&card_out)
            .unwrap()
            .contains("REALMARK CARD for bench-demo")
    );
    assert_eq!(
        parsed["artifacts"]["telemetry_path"],
        telemetry_out.to_str().unwrap()
    );
    assert_eq!(parsed["artifacts"]["card_path"], card_out.to_str().unwrap());

    // Confirm fake_tesserax actually ran and was cleanly terminated after bench exited.
    let pid: i32 = fs::read_to_string(&pid_file)
        .expect("server pid recorded")
        .trim()
        .parse()
        .expect("parse pid");
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline && is_pid_alive(pid) {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !is_pid_alive(pid),
        "fake_tesserax (pid {pid}) must be terminated after kindling bench exits"
    );

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn bench_endpoint_mode_and_recipes_bench_alias_work_without_tesserax() {
    let root = temp_dir("endpoint-mode");
    let state_dir = root.join("state");
    let mock_realmark = write_mock_realmark(&root);

    // Lightweight mock OpenAI server so endpoint mode exercises real HTTP without tesserax.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let svc = service_fn(|req: Request<Incoming>| async move {
                    let body = match req.uri().path() {
                        "/v1/models" => r#"{"object":"list","data":[{"id":"remote-model"}]}"#,
                        "/v1/embeddings" => r#"{"object":"list","data":[]}"#,
                        _ => r#"{"error":"not found"}"#,
                    };
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(body)))
                            .unwrap(),
                    )
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let endpoint_url = format!("http://127.0.0.1:{port}/v1");

    // Exercise `kindling recipes bench` alias + `KINDLING_REALMARK_BIN` + `KINDLING_OFFLINE=1`
    // (proving tesserax is never needed or fetched in endpoint mode).
    let output = tokio::process::Command::new(kindling_bin())
        .env("KINDLING_OFFLINE", "1")
        .env("KINDLING_REALMARK_BIN", &mock_realmark)
        .args([
            "recipes",
            "bench",
            "--url",
            &endpoint_url,
            "--model",
            "remote-model",
            "--api-key-env",
            "CUSTOM_TOKEN_ENV",
            "--probe-only",
            "--realmark-arg",
            "--seed",
            "--realmark-arg",
            "123",
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--json",
        ])
        .output()
        .await
        .expect("run kindling recipes bench endpoint mode");

    srv.abort();

    assert!(
        output.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let parsed: Value = serde_json::from_slice(&output.stdout).expect("valid JSON stdout");
    assert_eq!(parsed["schema"], "kindling-bench-v1");
    assert_eq!(parsed["status"], "ok");
    assert_eq!(parsed["target"]["mode"], "endpoint");
    assert!(parsed["target"]["recipe"].is_null());
    assert!(parsed["target"]["recipe_sha256"].is_null());
    assert_eq!(parsed["target"]["model"], "remote-model");
    assert_eq!(parsed["target"]["base_url"], endpoint_url);
    assert!(parsed["environment"]["tesserax_version"].is_null());
    assert_eq!(parsed["realmark"]["mode"], "probe_only");
    assert_eq!(parsed["realmark"]["observed_model"], "remote-model");
    assert_eq!(
        parsed["realmark"]["echo_argv"]["api_key_env"],
        "CUSTOM_TOKEN_ENV"
    );
    assert_eq!(
        parsed["realmark"]["echo_argv"]["unknown"],
        serde_json::json!(["--seed", "123"])
    );
    assert!(parsed["artifacts"]["telemetry_path"].is_null());
    assert!(parsed["artifacts"]["card_path"].is_null());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn bench_partial_summary_and_nonzero_exit_still_emit_json_and_teardown_tesserax() {
    let root = temp_dir("partial-fail");
    let state_dir = root.join("state");
    let (recipe_path, _) = write_recipe_file(&root, "partial-demo");
    let mock_realmark = write_mock_realmark(&root);
    let out_path = root.join("partial.json");
    let pid_file = root.join("tesserax.pid");

    let output = Command::new(kindling_bin())
        .env("MOCK_STATUS", "partial")
        .env("MOCK_EXIT_CODE", "2")
        .env("MOCK_TERM_REASON", "server returned 429 overload")
        .env("MOCK_RECORD_SERVER_PID_FILE", &pid_file)
        .args([
            "bench",
            recipe_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--tesserax",
            fake_tesserax_bin().to_str().unwrap(),
            "--realmark",
            mock_realmark.to_str().unwrap(),
            "--lanes",
            "1,2",
            "--json",
            "--out",
            out_path.to_str().unwrap(),
        ])
        .output()
        .expect("run kindling bench with partial failure");

    assert_eq!(
        output.status.code(),
        Some(2),
        "expected exit code 2, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let parsed: Value =
        serde_json::from_slice(&output.stdout).expect("strict JSON on non-zero exit");
    assert_eq!(parsed["schema"], "kindling-bench-v1");
    assert_eq!(parsed["status"], "partial");
    assert_eq!(parsed["realmark"]["status"], "partial");
    assert!(
        parsed["error"]
            .as_str()
            .unwrap_or("")
            .contains("server returned 429 overload"),
        "expected error message in envelope, got: {parsed}"
    );

    let file_json: Value =
        serde_json::from_str(&fs::read_to_string(&out_path).unwrap()).expect("valid --out JSON");
    assert_eq!(file_json, parsed);

    // Ensure fake_tesserax was cleaned up even on non-zero Realmark exit.
    let pid: i32 = fs::read_to_string(&pid_file)
        .expect("server pid recorded")
        .trim()
        .parse()
        .expect("parse pid");
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline && is_pid_alive(pid) {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !is_pid_alive(pid),
        "fake_tesserax (pid {pid}) must be terminated even when realmark fails"
    );

    let _ = fs::remove_dir_all(&root);
}

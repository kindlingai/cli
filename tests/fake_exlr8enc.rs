use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) != Some("site") {
        // Invoked directly by `cargo test` without subcommand.
        return;
    }

    if let Ok(code_str) = std::env::var("FAKE_EXLR8ENC_EXIT_CODE")
        && let Ok(code) = code_str.trim().parse::<i32>()
    {
        std::process::exit(code);
    }

    let mut pause_file: Option<PathBuf> = None;
    let mut work_dir: Option<PathBuf> = None;
    let mut url = String::new();
    let mut hf_cache = String::new();
    let mut cache_gb = String::new();

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--pause-on" if i + 1 < args.len() => {
                if let Some(p) = args[i + 1].strip_prefix("file:") {
                    pause_file = Some(PathBuf::from(p));
                }
                i += 2;
            }
            "--work" if i + 1 < args.len() => {
                work_dir = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--url" if i + 1 < args.len() => {
                url = args[i + 1].clone();
                i += 2;
            }
            "--hf-cache" if i + 1 < args.len() => {
                hf_cache = args[i + 1].clone();
                i += 2;
            }
            "--cache-gb" if i + 1 < args.len() => {
                cache_gb = args[i + 1].clone();
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }

    let work_file = std::env::var("FAKE_EXLR8ENC_WORK_FILE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            work_dir
                .clone()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("work.log")
        });

    if let Some(ref wd) = work_dir {
        let _ = fs::create_dir_all(wd);
        let meta = json!({
            "args": args,
            "url": url,
            "hf_cache": hf_cache,
            "hf_endpoint": std::env::var("HF_ENDPOINT").ok(),
            "has_hf_token": std::env::var_os("HF_TOKEN").is_some(),
            "cache_gb": cache_gb,
            "has_key": std::env::var("EXLR8ENC_KEY").is_ok(),
            "vram_mb": std::env::var("EXLR8ENC_VRAM_MB").ok(),
            "ze_affinity_mask": std::env::var("ZE_AFFINITY_MASK").ok(),
        });
        let _ = fs::write(wd.join("started.json"), meta.to_string());
    }

    if let Some(parent) = work_file.parent() {
        let _ = fs::create_dir_all(parent);
    }

    loop {
        let paused = pause_file.as_ref().is_some_and(|p| p.exists());
        if !paused
            && let Ok(mut f) = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&work_file)
        {
            let _ = writeln!(f, "work");
            let _ = f.flush();
        }
        thread::sleep(Duration::from_millis(100));
    }
}

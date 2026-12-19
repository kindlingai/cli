use super::*;
use crate::paths::write_atomic;
use crate::proto::{DesiredInstance, DesiredState, InstanceKnobs, PersistedDesired};
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-logs-test-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn sample_instance(id: &str, catalog_id: &str, served_name: Option<&str>) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq: 1,
        catalog_id: catalog_id.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"{catalog_id}\"\n[weights]\nhf = \"kindlingai/test@0123456789abcdef0123456789abcdef01234567\"\n"
        ),
        budget_bytes: 1 << 30,
        disk_bytes: 1 << 30,
        min_tesserax: None,
        knobs: InstanceKnobs {
            max_model_len: None,
            slots: None,
            served_model_name: served_name.map(str::to_string),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

fn write_and_tail(path: &Path, text: &str, count: usize) -> (Vec<String>, u64) {
    fs::write(path, text).unwrap();
    read_tail_lines(path, count).unwrap()
}

#[test]
fn tail_handles_edges() {
    let dir = temp_dir("tail");

    for (name, text, expected, offset) in [
        ("empty.log", "", &[][..], 0),
        ("short.log", "alpha\nbeta\n", &["alpha", "beta"], 11),
    ] {
        let (lines, off) = write_and_tail(&dir.join(name), text, 10);
        assert_eq!(lines, expected, "{name}");
        assert_eq!(off, offset, "{name}");
    }

    // Over N lines, multi-chunk, with multi-byte UTF-8.
    let long = dir.join("long.log");
    let mut content = String::new();
    for i in 0..800 {
        content.push_str(&format!(
            "line-{i:04}: 23\u{2192}60 tokens \u{2014} café-🚀-padding-0123456789\n"
        ));
    }
    let (lines, off) = write_and_tail(&long, &content, 5);
    assert_eq!(off, content.len() as u64);
    assert_eq!(lines.len(), 5);
    assert!(lines[0].starts_with("line-0795: 23\u{2192}60"));
    assert!(lines[4].starts_with("line-0799: 23\u{2192}60"));

    // N = 0: empty, full offset.
    let (zero, off_z) = read_tail_lines(&long, 0).unwrap();
    assert!(zero.is_empty());
    assert_eq!(off_z, content.len() as u64);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn resolves_log_targets() {
    let dir = temp_dir("resolve");
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let persisted = PersistedDesired {
        generation: 1,
        desired: DesiredState {
            instances: vec![
                sample_instance(
                    "inst11110001",
                    "qwen4-35b-a3b-exlr8-tessera-1x-mac-16gb",
                    Some("qwen4-35b-a3b"),
                ),
                sample_instance(
                    "inst22220002",
                    "qwen3-asr-1.7b-metal",
                    Some("qwen3-asr-1.7b"),
                ),
            ],
            ..Default::default()
        },
    };
    write_atomic(
        &paths.desired_file(),
        &serde_json::to_vec(&persisted).unwrap(),
        false,
    )
    .unwrap();

    for (query, id) in [
        ("inst11110001", "inst11110001"),
        ("qwen4-35b-a3b", "inst11110001"),
        ("qwen3-asr-1.7b-metal", "inst22220002"),
        ("qwen4", "inst11110001"),
    ] {
        let target = resolve_target(&paths, query, None).unwrap();
        assert_eq!(target.instance_id, id, "{query}");
        assert_eq!(target.log_path, paths.instance_log_file(id), "{query}");
    }
    for (query, message) in [
        ("qwen", "ambiguous"),
        ("does-not-exist", "no instance matching"),
    ] {
        let err = resolve_target(&paths, query, None).unwrap_err();
        assert!(err.to_string().contains(message), "{query}: {err}");
    }

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn follow_handles_truncation() {
    let dir = temp_dir("follow");
    let log_path = dir.join("instance.log");
    let (initial, offset) = write_and_tail(&log_path, "initial line\n", 10);
    assert_eq!(initial, vec!["initial line"]);

    let (tx, rx) = watch::channel(false);
    let writer_path = log_path.clone();
    let appender = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        {
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&writer_path)
                .unwrap();
            writeln!(f, "appended one").unwrap();
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        // Simulate truncation/rotation.
        fs::write(&writer_path, "rotated\n").unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        let _ = tx.send(true);
    });

    let mut captured: Vec<u8> = Vec::new();
    follow_log_file(
        &log_path,
        offset,
        &mut captured,
        Duration::from_millis(15),
        rx,
    )
    .await
    .unwrap();
    appender.await.unwrap();

    let text = String::from_utf8(captured).unwrap();
    for line in ["appended one\n", "rotated\n"] {
        assert!(text.contains(line), "expected {line:?} in {text:?}");
    }

    let _ = fs::remove_dir_all(&dir);
}

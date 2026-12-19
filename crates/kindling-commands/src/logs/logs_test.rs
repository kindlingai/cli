use super::*;
use kindling_testkit::temp_state_dir as temp_dir;
use kindling_testkit_commands::{log_paths, long_log, rotating_log};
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
    let long = dir.join("long.log");
    let content = long_log();
    let (lines, off) = write_and_tail(&long, &content, 5);
    assert_eq!(off, content.len() as u64);
    assert_eq!(lines.len(), 5);
    assert!(lines[0].starts_with("line-0795: 23\u{2192}60"));
    assert!(lines[4].starts_with("line-0799: 23\u{2192}60"));
    let (zero, off_z) = read_tail_lines(&long, 0).unwrap();
    assert!(zero.is_empty());
    assert_eq!(off_z, content.len() as u64);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn resolves_log_targets() {
    let (dir, paths) = log_paths();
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

    let (rx, appender) = rotating_log(&log_path);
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

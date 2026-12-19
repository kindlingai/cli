use super::*;
use crate::paths::InstallMode;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_paths(label: &str) -> (PathBuf, Paths) {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-models-cli-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

#[test]
fn lists_and_removes() {
    let (dir, paths) = temp_paths("ls-rm");

    // 1. <state>/weights/kindlingai/alpha
    let w_dir = paths.weights_dir().join("kindlingai").join("alpha");
    fs::create_dir_all(&w_dir).unwrap();
    fs::write(w_dir.join("model.bin"), vec![1u8; 4096]).unwrap();

    // 2. <state>/recipes/hf/kindlingai/beta
    let hf_dir = paths.recipes_hf_dir().join("kindlingai").join("beta");
    fs::create_dir_all(&hf_dir).unwrap();
    fs::write(hf_dir.join("weights.safetensors"), vec![2u8; 8192]).unwrap();

    // 3. <state>/loader/models/kindlingai--gamma
    let loader_dir = paths.loader_dir().join("models").join("kindlingai--gamma");
    fs::create_dir_all(&loader_dir).unwrap();
    fs::write(loader_dir.join("shard.bin"), vec![3u8; 2048]).unwrap();

    let models = list_cached_models(&paths);
    assert_eq!(models.len(), 3);
    assert_eq!(models[0].repo, "kindlingai/alpha");
    assert_eq!(models[0].source, "weights");
    assert_eq!(models[0].bytes, 4096);

    assert_eq!(models[1].repo, "kindlingai/beta");
    assert_eq!(models[1].source, "recipes/hf");
    assert_eq!(models[1].bytes, 8192);

    assert_eq!(models[2].repo, "kindlingai/gamma");
    assert_eq!(models[2].source, "loader");
    assert_eq!(models[2].bytes, 2048);

    // Remove kindlingai/alpha
    let rep = remove_cached_model(&paths, "kindlingai/alpha", false).unwrap();
    assert_eq!(rep.freed_bytes, 4096);
    assert!(!w_dir.exists());

    // Remove kindlingai/gamma
    let rep_g = remove_cached_model(&paths, "kindlingai/gamma", false).unwrap();
    assert_eq!(rep_g.freed_bytes, 2048);
    assert!(!loader_dir.exists());

    // Reject traversal
    assert!(remove_cached_model(&paths, "../etc/passwd", false).is_err());

    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn token_enforces_0600() {
    let (dir, paths) = temp_paths("hf-token");

    let st0 = hf_token_status(&paths);
    assert!(!st0.configured);

    let token_path = set_hf_token(&paths, "hf_secret_1234567890").unwrap();
    assert_eq!(token_path, paths.hf_token_file());
    let mode = fs::metadata(&token_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    let st1 = hf_token_status(&paths);
    assert!(st1.configured);
    assert_eq!(st1.mode_octal.as_deref(), Some("0600"));
    assert!(!st1.preview.as_deref().unwrap_or("").contains("1234567890"));

    assert!(clear_hf_token(&paths).unwrap());
    assert!(!clear_hf_token(&paths).unwrap());
    assert!(!hf_token_status(&paths).configured);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn masked_reader_edits() {
    // Basic paste with bracketed paste sequences and Enter.
    let mut out = Vec::new();
    let input = b"\x1b[200~hf_abc123\x1b[201~\r";
    let tok = read_masked_token(&input[..], &mut out, "Enter Hugging Face token: ").unwrap();
    assert_eq!(tok, "hf_abc123");
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "Enter Hugging Face token: *********\n"
    );

    // Backspace and Ctrl-U edit handling.
    let mut out = Vec::new();
    let input = b"wrong\x15hf_abX\x7fc\n";
    let tok = read_masked_token(&input[..], &mut out, "Prompt: ").unwrap();
    assert_eq!(tok, "hf_abc");
    let rendered = String::from_utf8(out).unwrap();
    assert!(rendered.starts_with("Prompt: "));
    assert!(!rendered.contains("hf_abc"));
    assert!(!rendered.contains("wrong"));

    // Ctrl-C cancels cleanly.
    let mut out = Vec::new();
    let err = read_masked_token(&b"hf_partial\x03"[..], &mut out, "Prompt: ").unwrap_err();
    assert!(err.to_string().contains("cancelled"));
}

#[cfg(unix)]
#[test]
fn unreadable_is_configured() {
    let (dir, paths) = temp_paths("hf-token-unreadable");
    let token_path = set_hf_token(&paths, "hf_secret_unreadable_12345").unwrap();
    fs::set_permissions(&token_path, fs::Permissions::from_mode(0o000)).unwrap();

    let can_still_read = fs::read_to_string(&token_path).is_ok();
    let st = hf_token_status(&paths);
    assert!(st.configured);
    if !can_still_read {
        assert_eq!(st.preview, None);
        assert_eq!(st.mode_octal.as_deref(), Some("0000"));
    }

    let _ = fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn normalizes_weights_dir() {
    let (dir, paths) = temp_paths("weights-dir");
    let external = dir.join("existing-tessera");
    let hf_repo = external.join("hf").join("kindlingai").join("qwen4-test");
    fs::create_dir_all(&hf_repo).unwrap();
    fs::write(hf_repo.join("model.safetensors"), vec![7u8; 1024]).unwrap();

    let st0 = weights_dir_status(&paths);
    assert!(!st0.custom);
    assert_eq!(st0.source, "default");

    // Pointing at `<external>/hf` normalizes cleanly to `<external>`.
    let (resolved, normalized) = set_weights_dir(&paths, &external.join("hf")).unwrap();
    assert!(normalized);
    assert_eq!(resolved, fs::canonicalize(&external).unwrap());

    let st1 = weights_dir_status(&paths);
    assert!(st1.custom);
    assert_eq!(st1.source, "config");
    assert_eq!(st1.path, resolved);
    assert_eq!(paths.recipes_hf_dir(), resolved.join("hf"));

    let models = list_cached_models(&paths);
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].repo, "kindlingai/qwen4-test");
    assert_eq!(models[0].bytes, 1024);

    assert!(clear_weights_dir(&paths).unwrap());
    assert!(!clear_weights_dir(&paths).unwrap());
    assert!(!weights_dir_status(&paths).custom);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn p2p_requirement_check() {
    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let rev = "1111111111111111111111111111111111111111";
    let p2p_only = format!(
        "name = \"p2p-only\"\n[weights]\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\nrevision = \"abc1234\"\n"
    );
    let dual = format!(
        "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual@{rev}\"\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\n"
    );

    assert!(check_p2p_required(&p2p_only, true, "p2p-only").is_ok());
    let err = check_p2p_required(&p2p_only, false, "p2p-only")
        .unwrap_err()
        .to_string();
    assert!(err.contains("peer-to-peer"), "{err}");
    assert!(err.contains("--no-p2p"), "{err}");

    // Dual-source recipe falls back to Hub when peer-to-peer is disabled.
    assert!(check_p2p_required(&dual, false, "dual").is_ok());
}

#[tokio::test]
async fn pull_needs_p2p() {
    let (dir, paths) = temp_paths("pull-no-p2p");
    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let recipe_path = dir.join("p2p-only.toml");
    fs::write(
        &recipe_path,
        format!(
            "name = \"p2p-only\"\n[weights]\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\nrevision = \"abc1234\"\n"
        ),
    )
    .unwrap();

    let err = pull_model(
        &paths,
        Path::new("/nonexistent/tesserax"),
        recipe_path.to_str().unwrap(),
        None,
        None,
        P2pEnv {
            p2p: false,
            p2p_seed: false,
        },
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("peer-to-peer"), "{err}");
    assert!(err.contains("--no-p2p"), "{err}");

    #[cfg(unix)]
    {
        // Also verify tesserax returning a P2P-disabled stderr message surfaces cleanly.
        let fake_bin = dir.join("fake-tesserax");
        fs::write(
            &fake_bin,
            "#!/bin/sh\necho 'error: peer-to-peer is disabled via TESSERA_NO_P2P' >&2\nexit 1\n",
        )
        .unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        let err = pull_model(
            &paths,
            &fake_bin,
            "kindlingai/raw-model",
            None,
            None,
            P2pEnv {
                p2p: false,
                p2p_seed: false,
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("requires peer-to-peer downloads"), "{err}");
    }

    let _ = fs::remove_dir_all(&dir);
}

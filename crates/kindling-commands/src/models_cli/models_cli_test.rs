use super::*;
use kindling_testkit_commands::{magnets, models, temp_paths};
#[test]
fn lists_and_removes() {
    let (dir, paths) = temp_paths("ls-rm");
    let (w_dir, loader_dir) = models(&paths);
    let models = list_cached_models(&paths);
    assert_eq!(models.len(), 3);
    for (model, (repo, source, bytes)) in models.iter().zip([
        ("kindlingai/alpha", "weights", 4096),
        ("kindlingai/beta", "recipes/hf", 8192),
        ("kindlingai/gamma", "loader", 2048),
    ]) {
        assert_eq!(
            (&*model.repo, &*model.source, model.bytes),
            (repo, source, bytes)
        );
    }
    let rep = remove_cached_model(&paths, "kindlingai/alpha", false).unwrap();
    assert_eq!(rep.freed_bytes, 4096);
    assert!(!w_dir.exists());
    let rep_g = remove_cached_model(&paths, "kindlingai/gamma", false).unwrap();
    assert_eq!(rep_g.freed_bytes, 2048);
    assert!(!loader_dir.exists());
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
    let mut out = Vec::new();
    let input = b"\x1b[200~hf_abc123\x1b[201~\r";
    let tok = read_masked_token(&input[..], &mut out, "Enter Hugging Face token: ").unwrap();
    assert_eq!(tok, "hf_abc123");
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "Enter Hugging Face token: *********\n"
    );
    let mut out = Vec::new();
    let input = b"wrong\x15hf_abX\x7fc\n";
    let tok = read_masked_token(&input[..], &mut out, "Prompt: ").unwrap();
    assert_eq!(tok, "hf_abc");
    let rendered = String::from_utf8(out).unwrap();
    assert!(rendered.starts_with("Prompt: "));
    assert!(!rendered.contains("hf_abc"));
    assert!(!rendered.contains("wrong"));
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
    let (p2p_only, dual) = magnets();
    assert!(check_p2p_required(&p2p_only, true, "p2p-only").is_ok());
    let err = check_p2p_required(&p2p_only, false, "p2p-only")
        .unwrap_err()
        .to_string();
    assert!(err.contains("peer-to-peer"), "{err}");
    assert!(err.contains("--no-p2p"), "{err}");
    assert!(check_p2p_required(&dual, false, "dual").is_ok());
}

#[tokio::test]
async fn pull_needs_p2p() {
    let (dir, paths) = temp_paths("pull-no-p2p");
    let recipe = dir.join("p2p-only.toml");
    fs::write(&recipe, magnets().0).unwrap();
    let disabled = P2pEnv {
        p2p: false,
        p2p_seed: false,
    };
    let bin = Path::new("/nonexistent/tesserax");
    let err = pull_model(&paths, bin, recipe.to_str().unwrap(), None, None, disabled)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("peer-to-peer") && err.contains("--no-p2p"),
        "{err}"
    );
    #[cfg(unix)]
    {
        let fake = kindling_testkit_commands::disabled_engine(&dir);
        let err = pull_model(&paths, &fake, "kindlingai/raw-model", None, None, disabled)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("requires peer-to-peer downloads"), "{err}");
    }
    let _ = fs::remove_dir_all(dir);
}

use super::*;
use kindling_testkit::assets::*;

#[test]
fn allowlist_is_complete() {
    for name in ["tesserax", "model-loader", "mentat", "exlr8enc", "realmark"] {
        assert!(is_allowed_component_name(name));
    }
    assert!(!is_allowed_component_name("unknown-bin"));
}

#[test]
fn asset_fallback_order() {
    let mut manifest = ComponentManifest {
        name: "realmark".into(),
        version: "v19".into(),
        assets: BTreeMap::new(),
    };
    for (key, suffix, digit, bin) in [
        ("any", "any", "0", "ripal.py"),
        ("darwin-arm64", "plat", "1", "realmark"),
        ("darwin-arm64-metal", "specific", "2", "realmark-metal"),
    ] {
        let url = format!("https://app.kindlingai.dev/dl/{suffix}");
        manifest.assets.insert(
            key.into(),
            ComponentAsset {
                url,
                sha256: digit.repeat(64),
                bin: bin.into(),
                format: None,
                files: None,
                file_sha256s: None,
            },
        );
        let (selected, asset) = select_asset(&manifest, "darwin-arm64", "metal").unwrap();
        assert_eq!(selected, key, "{key}");
        assert_eq!(asset.bin, bin, "{key}");
        let fallback = select_asset(&manifest, "linux-x64", "cuda").unwrap();
        assert_eq!(fallback.0, "any", "{key}");
    }
}

#[test]
fn tarball_rejects_traversal() {
    let (root, paths) = temp_paths("traversal");
    let dest = paths.component_version_dir("tesserax", "0.6.12");
    for (archive, message) in unsafe_archives().into_iter().zip(["traversal", "non-file"]) {
        let err = extract_tarball_binaries(&archive, &dest, &["tesserax"]).unwrap_err();
        assert!(err.to_string().contains(message), "got: {err}");
        assert!(!dest.exists());
    }
    let _ = fs::remove_dir_all(root);
}
#[test]
fn missing_dll_invalidates() {
    let (root, paths) = temp_paths("missing-dll");
    let bin = crate::paths::TESSERAX_BIN;
    let dir = write_cached(&paths, COMPONENT_TESSERAX, "1.0.0", bin, b"binary");
    let meta = serde_json::json!({
        "asset_key": "windows-x64", "format": "tar.gz", "bin": bin,
        "files": { (bin): "hash", "nvrtc.dll": "hash" }
    });
    fs::write(dir.join(INSTALLED_META_FILENAME), meta.to_string()).unwrap();
    repoint_component_current(&paths, COMPONENT_TESSERAX, "1.0.0").unwrap();
    let resolve = || crate::resolve_tesserax_bin_from(&paths, None, None, None, None);
    assert_eq!(resolve(), None);
    let older = write_cached(&paths, COMPONENT_TESSERAX, "0.9.0", bin, b"older");
    let fallback = resolve().unwrap();
    assert_eq!(fallback, older.join(bin));
    assert_eq!(
        crate::resolve_installed_tesserax_version(&paths, Some(&fallback)),
        "0.9.0"
    );
    fs::write(dir.join("nvrtc.dll"), b"runtime").unwrap();
    assert_eq!(
        resolve(),
        Some(paths.component_current_link(COMPONENT_TESSERAX).join(bin))
    );
    let _ = fs::remove_dir_all(root);
}

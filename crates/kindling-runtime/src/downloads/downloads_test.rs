use super::*;
use crate::paths::InstallMode;
#[cfg(unix)]
use std::os::unix::fs::symlink;

const REV: &str = "0123456789abcdef0123456789abcdef01234567";
const OTHER: &str = "fedcba9876543210fedcba9876543210fedcba98";

fn pin(id: &str, repo: &str, rev: &str) -> DownloadPin {
    DownloadPin {
        id: id.into(),
        repo: repo.into(),
        revision: rev.into(),
        ..Default::default()
    }
}

fn temp_paths(tag: &str) -> Paths {
    let dir = std::env::temp_dir().join(format!("kindling-dl-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    Paths::with_root(dir, InstallMode::User)
}

#[test]
fn pins_are_validated() {
    assert!(valid_pin(&pin("abc123def456", "owner/name", REV)));
    for bad in [
        pin("short", "owner/name", REV),
        pin("ABC123DEF456", "owner/name", REV),
        pin("abc123def456", "owner/../name", REV),
        pin("abc123def456", "owner/name", "main"),
        pin("abc123def456", "owner/name", &REV.to_uppercase()),
        DownloadPin {
            nodes: vec!["n1".into()],
            ..pin("abc123def456", "owner/name", REV)
        },
        DownloadPin {
            include: vec!["*.json".into()],
            ..pin("abc123def456", "owner/name", REV)
        },
    ] {
        assert!(!valid_pin(&bad), "{bad:?}");
    }
}

#[test]
fn purge_exact_revision() {
    let paths = temp_paths("purge");
    let base = paths.recipes_hf_dir().join("owner/name");
    fs::create_dir_all(base.join(REV)).unwrap();
    fs::create_dir_all(base.join(OTHER)).unwrap();
    fs::write(base.join(REV).join("w.bin"), b"x").unwrap();
    assert_eq!(purge_revision(&paths, "owner/name", REV), Ok(true));
    assert!(!base.join(REV).exists());
    assert!(base.join(OTHER).exists());
    assert_eq!(purge_revision(&paths, "owner/name", REV), Ok(false));
    assert_eq!(purge_revision(&paths, "owner/name", OTHER), Ok(true));
    assert!(!paths.recipes_hf_dir().join("owner").exists());
    assert!(purge_revision(&paths, "owner/name", "main").is_err());
    assert!(purge_revision(&paths, "../x", REV).is_err());
    let _ = fs::remove_dir_all(paths.root());
}

#[cfg(unix)]
#[test]
fn purge_refuses_symlinked_entries() {
    let paths = temp_paths("symlink");
    let outside = paths.root().join("outside");
    fs::create_dir_all(outside.join("name").join(REV)).unwrap();
    fs::write(outside.join("name").join(REV).join("keep"), b"x").unwrap();
    fs::create_dir_all(paths.recipes_hf_dir()).unwrap();
    symlink(&outside, paths.recipes_hf_dir().join("owner")).unwrap();
    assert!(purge_revision(&paths, "owner/name", REV).is_err());
    assert!(purge_repo(&paths, "owner/name").is_err());
    assert!(outside.join("name").join(REV).join("keep").exists());
    let _ = fs::remove_dir_all(paths.root());
}

#[test]
fn reuse_needs_marker() {
    let paths = temp_paths("cached");
    let dir = paths.recipes_hf_dir().join("owner/name").join(REV);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("model.safetensors.part"), b"x").unwrap();
    let want = [("owner/name".to_string(), REV.to_string())];
    assert!(!revisions_cached(&paths, &want));
    fs::write(dir.join(".complete.file-config"), b"").unwrap();
    assert!(!revisions_cached(&paths, &want));
    fs::write(dir.join(".complete.nodraft"), b"").unwrap();
    assert!(revisions_cached(&paths, &want));
    fs::remove_file(dir.join(".complete.nodraft")).unwrap();
    fs::write(dir.join(".complete"), b"").unwrap();
    assert!(revisions_cached(&paths, &want));
    assert!(!revisions_cached(
        &paths,
        &[("owner/name".to_string(), OTHER.to_string())]
    ));
    let _ = fs::remove_dir_all(paths.root());
}

#[test]
fn remove_skips_pinned() {
    let paths = temp_paths("legacy");
    let dir = paths.recipes_hf_dir().join("owner/name").join(REV);
    fs::create_dir_all(&dir).unwrap();
    let repos = ["owner/name".to_string()];
    let pinned: BTreeSet<String> = ["owner/name".to_string()].into();
    assert!(!crate::guard::process_remove_weights(
        &paths,
        &repos,
        &[],
        &pinned
    ));
    assert!(dir.exists());
    assert!(crate::guard::process_remove_weights(
        &paths,
        &repos,
        &[],
        &BTreeSet::new()
    ));
    assert!(!dir.exists());
    let _ = fs::remove_dir_all(paths.root());
}

#[test]
fn failures_hide_output() {
    let out = classify_failure(["HTTP 401 Unauthorized for /secret/path/hf_xyz"].into_iter());
    assert_eq!(out, "Hugging Face token required on this machine");
    assert!(!out.contains("secret"));
    assert_eq!(classify_failure(["boom"].into_iter()), "download failed");
}

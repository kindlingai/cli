use super::*;
use crate::components::repoint_component_current;
use crate::paths::{InstallMode, Paths, TESSERAX_BIN};
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_paths(label: &str) -> (PathBuf, Paths) {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-lib-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let paths = Paths::with_root(dir.join("state"), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

fn write_exec(path: PathBuf) -> PathBuf {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&path, b"#!/bin/sh\necho ok\n").unwrap();
    paths::set_mode(&path, 0o755).unwrap();
    path
}

fn install(paths: &Paths, version: &str) -> PathBuf {
    let bin = paths
        .component_version_dir("tesserax", version)
        .join(TESSERAX_BIN);
    write_exec(bin)
}

#[test]
fn bin_precedence_order() {
    let (base, paths) = temp_paths("tesserax-prec");
    let path_dir = base.join("path-bin");
    let on_path = write_exec(path_dir.join(TESSERAX_BIN));
    let exe_dir = base.join("exe-dir");
    let exe = write_exec(exe_dir.join(paths::KINDLING_BIN));
    let resolve = |flag, env| {
        resolve_tesserax_bin_from(&paths, flag, env, Some(&exe), Some(path_dir.as_os_str()))
    };
    assert_eq!(resolve(None, None), Some(on_path));

    let sibling = write_exec(exe_dir.join(TESSERAX_BIN));
    assert_eq!(resolve(None, None), Some(sibling));
    install(&paths, "0.6.11");
    let latest = install(&paths, "0.6.12");
    assert_eq!(resolve(None, None), Some(latest));
    repoint_component_current(&paths, "tesserax", "0.6.11").unwrap();
    let current = paths.component_current_link("tesserax").join(TESSERAX_BIN);
    assert_eq!(resolve(None, None), Some(current));

    let env = "/custom/env/tesserax";
    let flag = Path::new("/custom/flag/tesserax");
    for (explicit, expected) in [(None, Path::new(env)), (Some(flag), flag)] {
        let actual = resolve(explicit, Some(env));
        assert_eq!(actual, Some(expected.to_owned()), "{explicit:?}");
    }
    let _ = fs::remove_dir_all(base);
}

#[test]
fn prefers_current_version() {
    let (base, paths) = temp_paths("tesserax-ver");
    let version = |bin| resolve_installed_tesserax_version(&paths, bin);
    assert_eq!(version(None), tesserax_version());
    let bin = install(&paths, "0.7.0");
    assert_eq!(version(Some(&bin)), "0.7.0");
    let external = Path::new("/usr/local/bin/tesserax");
    assert_eq!(version(Some(external)), tesserax_version());
    install(&paths, "0.7.1");
    repoint_component_current(&paths, "tesserax", "0.7.1").unwrap();
    assert_eq!(version(None), "0.7.1");
    assert_eq!(version(Some(&bin)), "0.7.0");
    let _ = fs::remove_dir_all(base);
}

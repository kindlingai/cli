use super::*;
use crate::components::repoint_component_current;
use crate::paths::{InstallMode, Paths};
use std::ffi::OsString;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-lib-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_exec(path: &Path) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, b"#!/bin/sh\necho ok\n").unwrap();
    paths::set_mode(path, 0o755).unwrap();
}

#[test]
fn bin_precedence_order() {
    let base = temp_dir("tesserax-prec");
    let state = base.join("state");
    let paths = Paths::with_root(state, InstallMode::User);
    paths.ensure_layout().unwrap();

    let path_dir = base.join("path-bin");
    let path_tesserax = path_dir.join(paths::TESSERAX_BIN);
    write_exec(&path_tesserax);
    let path_env = OsString::from(path_dir.as_os_str());

    let exe_dir = base.join("exe-dir");
    let fake_exe = exe_dir.join(paths::KINDLING_BIN);
    write_exec(&fake_exe);

    // 4. Only on PATH -> returns PATH binary.
    assert_eq!(
        resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
        Some(path_tesserax.clone())
    );

    // 3. Legacy sibling <exe_dir>/tesserax beats PATH.
    let sibling = exe_dir.join(paths::TESSERAX_BIN);
    write_exec(&sibling);
    assert_eq!(
        resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
        Some(sibling.clone())
    );

    // 2b. Latest version under <state>/components/tesserax/ beats sibling.
    let v1_bin = paths
        .component_version_dir("tesserax", "0.6.11")
        .join(paths::TESSERAX_BIN);
    let v2_bin = paths
        .component_version_dir("tesserax", "0.6.12")
        .join(paths::TESSERAX_BIN);
    write_exec(&v1_bin);
    write_exec(&v2_bin);
    assert_eq!(
        resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
        Some(v2_bin.clone())
    );

    // 2a. <state>/components/tesserax/current/tesserax beats latest version scan.
    repoint_component_current(&paths, "tesserax", "0.6.11").unwrap();
    assert_eq!(
        resolve_tesserax_bin_from(&paths, None, None, Some(&fake_exe), Some(&path_env)),
        Some(
            paths
                .component_current_link("tesserax")
                .join(paths::TESSERAX_BIN)
        )
    );

    // 1b. KINDLING_TESSERAX_BIN env var beats component cache.
    assert_eq!(
        resolve_tesserax_bin_from(
            &paths,
            None,
            Some("/custom/env/tesserax"),
            Some(&fake_exe),
            Some(&path_env),
        ),
        Some(PathBuf::from("/custom/env/tesserax"))
    );

    // 1a. Explicit --tesserax flag beats env var.
    assert_eq!(
        resolve_tesserax_bin_from(
            &paths,
            Some(Path::new("/custom/flag/tesserax")),
            Some("/custom/env/tesserax"),
            Some(&fake_exe),
            Some(&path_env),
        ),
        Some(PathBuf::from("/custom/flag/tesserax"))
    );

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn prefers_current_version() {
    let base = temp_dir("tesserax-ver");
    let state = base.join("state");
    let paths = Paths::with_root(state, InstallMode::User);
    paths.ensure_layout().unwrap();

    // With nothing installed, falls back to compiled-in TESSERAX_VERSION.
    assert_eq!(
        resolve_installed_tesserax_version(&paths, None),
        tesserax_version()
    );

    // Without `current`, infer version from the binary's directory.
    let v_bin = paths
        .component_version_dir("tesserax", "0.7.0")
        .join(paths::TESSERAX_BIN);
    write_exec(&v_bin);
    assert_eq!(
        resolve_installed_tesserax_version(&paths, Some(&v_bin)),
        "0.7.0"
    );
    // External binaries fall back to the compiled-in version.
    assert_eq!(
        resolve_installed_tesserax_version(&paths, Some(Path::new("/usr/local/bin/tesserax"))),
        tesserax_version()
    );

    // Once components/tesserax/current points to 0.7.1, it wins over compiled-in TESSERAX_VERSION.
    let v2_bin = paths
        .component_version_dir("tesserax", "0.7.1")
        .join(paths::TESSERAX_BIN);
    write_exec(&v2_bin);
    repoint_component_current(&paths, "tesserax", "0.7.1").unwrap();
    assert_eq!(resolve_installed_tesserax_version(&paths, None), "0.7.1");
    assert_eq!(
        resolve_installed_tesserax_version(&paths, Some(&v_bin)),
        "0.7.0"
    );

    let _ = fs::remove_dir_all(&base);
}

use kindling::components::repoint_component_current;
use kindling::paths::{InstallMode, Paths};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

pub fn temp_state_dir(prefix: &str) -> (PathBuf, Paths) {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "kindling-components-cli-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (root, paths)
}

pub fn stage_unsigned(paths: &Paths) {
    // Unsigned fake: status reflects it, verify fails.
    let vdir = paths.component_version_dir("tesserax", "0.6.12");
    fs::create_dir_all(&vdir).unwrap();
    let bin = vdir.join("tesserax");
    fs::write(&bin, b"#!/bin/sh\necho fake\n").unwrap();
    let mut perms = fs::metadata(&bin).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&bin, perms).unwrap();
    repoint_component_current(paths, "tesserax", "0.6.12").unwrap();
}

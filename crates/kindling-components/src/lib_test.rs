use super::*;
use crate::components::repoint_component_current;
use crate::paths::TESSERAX_BIN;
use kindling_testkit::assets::{binary_paths as temp_paths, engine_file as install, write_exec};
use std::fs;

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

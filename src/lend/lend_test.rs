use super::*;

fn temp_paths() -> Paths {
    let dir = std::env::temp_dir().join(format!("kindling-lend-{}", rand::random::<u64>()));
    Paths::resolve(Some(dir)).unwrap()
}

#[test]
fn consent_round_trip() {
    let paths = temp_paths();
    assert!(!lend_enabled(&paths));
    set_on(&paths, true, true).unwrap();
    assert!(lend_enabled(&paths));
    set_lend_enabled(&paths, false).unwrap();
    assert!(!lend_enabled(&paths));
    fs::remove_dir_all(paths.root()).unwrap();
}

#[test]
fn refuses_off_linux() {
    let paths = temp_paths();
    let err = set_on(&paths, true, false).unwrap_err();
    assert!(err.to_string().contains("Linux"));
    assert!(!lend_enabled(&paths));
}

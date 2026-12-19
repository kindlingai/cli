use crate::paths::{Paths, write_atomic};
use anyhow::{Result, ensure};
use std::fs;

const CONSENT: &str = "lend_enabled";

pub fn lend_enabled(paths: &Paths) -> bool {
    fs::read(paths.root().join(CONSENT)).is_ok_and(|data| data == b"true")
}

pub fn set_lend_enabled(paths: &Paths, enabled: bool) -> Result<()> {
    set_on(paths, enabled, cfg!(target_os = "linux"))
}

fn set_on(paths: &Paths, enabled: bool, linux: bool) -> Result<()> {
    ensure!(!enabled || linux, "GPU lending requires Linux");
    write_atomic(
        paths.root().join(CONSENT).as_path(),
        if enabled { b"true" } else { b"false" },
        false,
    )
}

#[cfg(test)]
mod tests {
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
}

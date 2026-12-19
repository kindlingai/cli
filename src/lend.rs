use crate::paths::{Paths, write_atomic};
use anyhow::{Result, ensure};
use std::{fs, process::Command};

const CONSENT: &str = "lend_enabled";

pub fn lend_enabled(paths: &Paths) -> bool {
    fs::read(paths.root().join(CONSENT)).is_ok_and(|data| data == b"true")
}

pub fn set_lend_enabled(paths: &Paths, enabled: bool) -> Result<()> {
    set_with_check(paths, enabled, cfg!(target_os = "linux"), || {
        Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
    })
}

fn set_with_check(
    paths: &Paths,
    enabled: bool,
    linux: bool,
    docker_info: impl FnOnce() -> bool,
) -> Result<()> {
    if enabled {
        ensure!(linux, "GPU lending requires Linux");
        ensure!(
            docker_info(),
            "GPU lending requires Docker: docker info failed"
        );
    }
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
        set_with_check(&paths, true, true, || true).unwrap();
        assert!(lend_enabled(&paths));
        set_lend_enabled(&paths, false).unwrap();
        assert!(!lend_enabled(&paths));
        fs::remove_dir_all(paths.root()).unwrap();
    }

    #[test]
    fn refuses_without_linux_or_docker() {
        let paths = temp_paths();
        let err = set_with_check(&paths, true, false, || unreachable!()).unwrap_err();
        assert!(err.to_string().contains("Linux"));
        let err = set_with_check(&paths, true, true, || false).unwrap_err();
        assert!(err.to_string().contains("docker info"));
        assert!(!lend_enabled(&paths));
    }
}

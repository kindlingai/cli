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
mod lend_test;

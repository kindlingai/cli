mod auth_link_phase4_test;
mod bench_test;
mod campfire_phase6_test;
mod components_cli_test;
mod mentat_phase5_test;
mod portal;

mod standalone_phase2_test;
mod tune_test;
mod uninstall_test;
mod windows_port_test;

#[cfg(unix)]
mod auth;

#[cfg(unix)]
mod campfire;

#[cfg(unix)]
mod components;

#[cfg(unix)]
mod mentat;

mod portal_checks;

#[cfg(unix)]
mod standalone;

mod tune;

#[cfg(unix)]
fn assert_success(output: &std::process::Output, action: &str) {
    assert!(
        output.status.success(),
        "{action} failed ({:?})\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

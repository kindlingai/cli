//! Windows uninstall plan; `build_plan` is pure, so this runs on every OS.
use kindling::paths::InstallMode;
use kindling::uninstall::{CommandSpec, HostEnv, Platform, build_plan};
use std::path::PathBuf;

fn windows_env() -> HostEnv {
    HostEnv {
        platform: Platform::Windows,
        home: Some(PathBuf::from("home")),
        xdg_data_home: None,
        xdg_config_home: None,
        uid: 1,
        euid: 1,
        effective_user: None,
    }
}

#[test]
fn windows_plan_removes_task_and_path_entry() {
    for (mode, task, scope) in [
        (InstallMode::User, "Kindling", "User"),
        (InstallMode::System, "KindlingSystem", "Machine"),
    ] {
        let state = PathBuf::from("state");
        let plan = build_plan(&windows_env(), mode, Some(state.clone()), false).unwrap();

        assert_eq!(
            plan.pre_remove_commands,
            vec![
                CommandSpec::new("schtasks", &["/End", "/TN", task], true),
                CommandSpec::new("schtasks", &["/Delete", "/TN", task, "/F"], true),
            ]
        );
        assert!(plan.service_file.as_os_str().is_empty());
        assert!(plan.bin_link.as_os_str().is_empty());
        assert_eq!(plan.state_dir, state);

        let [post] = plan.post_remove_commands.as_slice() else {
            panic!("expected one post-remove command");
        };
        assert_eq!(post.program, "powershell");
        assert!(post.ignore_failure);
        assert_eq!(post.args[..2], ["-NoProfile", "-Command"]);
        assert!(post.args[2].starts_with(&format!("$s='{scope}'; $d='state\\current';")));
    }
}

#[test]
fn windows_plan_escapes_quotes_in_state_dir() {
    let plan = build_plan(
        &windows_env(),
        InstallMode::User,
        Some(PathBuf::from("it's")),
        false,
    )
    .unwrap();
    assert!(plan.post_remove_commands[0].args[2].contains("$d='it''s\\current';"));
    let plan = build_plan(
        &windows_env(),
        InstallMode::User,
        Some(PathBuf::from("O\u{2019}Brien")),
        false,
    )
    .unwrap();
    assert!(plan.post_remove_commands[0].args[2].contains("$d='O\u{2019}\u{2019}Brien\\current';"));
}

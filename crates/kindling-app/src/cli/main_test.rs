use super::*;

#[cfg(unix)]
#[tokio::test]
async fn gates_cluster_flags() {
    let root = std::env::temp_dir().join(format!("kindling-version-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let paths = Paths::with_root(root.clone(), crate::paths::InstallMode::User);
    let bin = root.join("tesserax");
    for (version, status, mentat) in [
        ("0.6.11", 0, false),
        ("0.7.2", 0, true),
        ("0.7.2", 1, false),
    ] {
        fs::write(
            &bin,
            format!(
                "#!/bin/sh\n[ \"$1\" = --version ] || exit 2\necho 'tesserax {version} commit=abc'\nexit {status}\n"
            ),
        )
        .unwrap();
        crate::paths::set_mode(&bin, 0o700).unwrap();
        let detected = runtime_tesserax_version(&paths, &bin).await;
        assert_eq!(crate::guard::tesserax_supports_mentat(&detected), mentat);
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn run_dispatch_compat() {
    // Non-TTY zero-arg `kindling run` => daemon mode (systemd/launchd/tests).
    assert!(should_run_as_daemon(None, None, false, None, None));

    // Systemd INVOCATION_ID or launchd XPC_SERVICE_NAME => daemon mode even on TTY.
    assert!(should_run_as_daemon(None, None, true, Some("abc123"), None));
    assert!(should_run_as_daemon(
        None,
        None,
        true,
        None,
        Some("dev.kindlingai.kindling")
    ));

    // Explicit --state-dir with no model => daemon mode.
    assert!(should_run_as_daemon(
        None,
        Some(Path::new("/tmp/state")),
        true,
        None,
        None
    ));

    // TTY, no args, no service env: usage, not daemon.
    assert!(!should_run_as_daemon(None, None, true, None, None));

    // A positional model always runs, even non-TTY or `--state-dir`.
    assert!(!should_run_as_daemon(
        Some("demo-model"),
        Some(Path::new("/tmp/state")),
        false,
        Some("abc123"),
        None
    ));
}

#[test]
fn parses_subcommands() {
    let cli = Cli::try_parse_from(["kindling", "run"]).unwrap();
    assert!(matches!(cli.command, Commands::Run { model: None, .. }));

    let cli = Cli::try_parse_from([
        "kindling",
        "run",
        "demo-recipe",
        "hello",
        "--max-model-len",
        "4096",
    ])
    .unwrap();
    match cli.command {
        Commands::Run {
            model,
            prompt,
            runtime: RuntimeArgs { max_model_len, .. },
            ..
        } => {
            assert_eq!(model.as_deref(), Some("demo-recipe"));
            assert_eq!(prompt.as_deref(), Some("hello"));
            assert_eq!(max_model_len, Some(4096));
        }
        _ => panic!("expected Run"),
    }

    let cli = Cli::try_parse_from([
        "kindling",
        "serve",
        "./recipe.toml",
        "-d",
        "--port",
        "9000",
        "--knobs",
        "max_model_len=8192,slots=4",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::Serve {
            detach: true,
            port: 9000,
            ..
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "hw", "--json"]).unwrap();
    assert!(matches!(cli.command, Commands::Doctor { json: true, .. }));

    let cli = Cli::try_parse_from([
        "kindling",
        "recipes",
        "fetch",
        "demo-id",
        "--out",
        "/tmp/out",
        "--history",
        "--ref",
        "main",
        "--repo",
        "kindlingai/recipes",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::Recipes {
            action: RecipeCommands::Fetch { history: true, .. }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "models", "hf-token", "status"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Models {
            action: ModelCommands::HfToken {
                action: HfTokenCommands::Status { .. }
            }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "status", "--json"]).unwrap();
    assert!(matches!(cli.command, Commands::Status { json: true, .. }));

    let cli = Cli::try_parse_from(["kindling", "ps", "--json"]).unwrap();
    assert!(matches!(cli.command, Commands::Status { json: true, .. }));

    let cli = Cli::try_parse_from([
        "kindling",
        "system",
        "daemon",
        "run",
        "--state-dir",
        "/tmp/s",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::System {
            action: SystemCommands::Daemon {
                action: DaemonCommands::Run { .. }
            }
        }
    ));

    // Hidden top-level compatibility alias for existing systemd/launchd/Windows services.
    let cli = Cli::try_parse_from(["kindling", "daemon", "run", "--state-dir", "/tmp/s"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Daemon {
            action: DaemonCommands::Run { .. }
        }
    ));

    for command in [
        "login", "logout", "whoami", "auth", "system", "mesh", "mentat", "loader",
    ] {
        assert!(
            Cli::try_parse_from(["kindling", command]).is_err(),
            "expected top-level `{command}` to be rejected"
        );
    }

    // Hidden compatibility commands must not appear in top-level --help.
    let help = <Cli as clap::CommandFactory>::command()
        .render_help()
        .to_string();
    for hidden in [
        "\n  daemon",
        "\n  components",
        "\n  link",
        "\n  unlink",
        "\n  mesh",
        "\n  loader",
        "\n  ps ",
    ] {
        assert!(
            !help.contains(hidden),
            "unexpected hidden/removed command `{hidden}` in top-level help:\n{help}"
        );
    }
    assert!(
        help.contains("\n  system"),
        "expected `system` in help:\n{help}"
    );
    assert!(
        help.contains("[alias: ps]"),
        "expected `ps` alias on `status` in help:\n{help}"
    );

    let cli = Cli::try_parse_from([
        "kindling",
        "auth",
        "login",
        "--device",
        "--portal",
        "https://app.kindlingai.dev",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::Auth {
            action: AuthCommands::Login {
                device: true,
                token: None,
                ..
            }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "auth", "whoami", "--json"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Auth {
            action: AuthCommands::Whoami { json: true, .. }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "auth", "logout", "--all"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Auth {
            action: AuthCommands::Logout { all: true, .. }
        }
    ));

    let cli = Cli::try_parse_from([
        "kindling",
        "auth",
        "link",
        "--adopt",
        "--name",
        "my-box",
        "--state-dir",
        "/tmp/s",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::Auth {
            action: AuthCommands::Link(LinkArgs {
                adopt: true,
                replace: false,
                ..
            })
        }
    ));

    // --adopt and --replace must conflict.
    assert!(Cli::try_parse_from(["kindling", "auth", "link", "--adopt", "--replace"]).is_err());

    let cli = Cli::try_parse_from(["kindling", "auth", "unlink", "--state-dir", "/tmp/s"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Auth {
            action: AuthCommands::Unlink { .. }
        }
    ));

    // Hidden top-level compatibility aliases for installers/Portal UI.
    let cli = Cli::try_parse_from(["kindling", "link", "--adopt"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Link(LinkArgs { adopt: true, .. })
    ));
    let cli = Cli::try_parse_from(["kindling", "unlink"]).unwrap();
    assert!(matches!(cli.command, Commands::Unlink { .. }));
    let cli = Cli::try_parse_from(["kindling", "components", "status"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Components {
            action: ComponentCommands::Status { .. }
        }
    ));

    let cli =
        Cli::try_parse_from(["kindling", "system", "mesh", "init", "--bind", "127.0.0.1"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::System {
            action: SystemCommands::Mesh {
                action: MeshCommands::Init { .. }
            }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "system", "mentat", "status", "--json"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::System {
            action: SystemCommands::Mesh {
                action: MeshCommands::Status { json: true, .. }
            }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "system", "mesh", "router", "up"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::System {
            action: SystemCommands::Mesh {
                action: MeshCommands::Router {
                    action: MeshRouterCommands::Up { .. }
                }
            }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "system", "loader", "peers", "--json"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::System {
            action: SystemCommands::Loader {
                action: LoaderCommands::Peers { json: true, .. }
            }
        }
    ));

    let cli =
        Cli::try_parse_from(["kindling", "system", "components", "status", "--json"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::System {
            action: SystemCommands::Components {
                action: ComponentCommands::Status { json: true, .. }
            }
        }
    ));

    let cli = Cli::try_parse_from([
        "kindling",
        "bench",
        "./recipe.toml",
        "--lanes",
        "1,2",
        "--json",
        "--out",
        "/tmp/out.json",
    ])
    .unwrap();
    assert!(matches!(cli.command, Commands::Bench(_)));

    let cli = Cli::try_parse_from([
        "kindling",
        "recipes",
        "bench",
        "--url",
        "http://127.0.0.1:8080/v1",
        "--model",
        "demo",
        "--probe-only",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::Recipes {
            action: RecipeCommands::Bench(_)
        }
    ));

    let cli = Cli::try_parse_from([
        "kindling",
        "system",
        "loader",
        "up",
        "--no-p2p",
        "--p2p-seed",
        "--p2p-rate",
        "50M",
        "--p2p-seed-rate",
        "10M",
        "--p2p-port-map",
        "--p2p-port",
        "6881",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::System {
            action: SystemCommands::Loader {
                action: LoaderCommands::Up {
                    no_p2p: true,
                    p2p_seed: true,
                    p2p_port_map: true,
                    p2p_port: Some(6881),
                    ..
                }
            }
        }
    ));

    let cli = Cli::try_parse_from([
        "kindling",
        "models",
        "pull",
        "demo",
        "--no-p2p",
        "--p2p-seed",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Commands::Models {
            action: ModelCommands::Pull {
                no_p2p: true,
                p2p_seed: true,
                ..
            }
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "run", "demo", "--no-p2p"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Run {
            launch: LaunchArgs {
                no_p2p: true,
                p2p_seed: false,
                ..
            },
            ..
        }
    ));

    let cli = Cli::try_parse_from(["kindling", "serve", "demo", "--p2p-seed"]).unwrap();
    assert!(matches!(
        cli.command,
        Commands::Serve {
            launch: LaunchArgs {
                no_p2p: false,
                p2p_seed: true,
                ..
            },
            ..
        }
    ));
}

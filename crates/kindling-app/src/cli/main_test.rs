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
    let state = Some(Path::new("/tmp/state"));
    let service = Some("abc123");
    let launchd = Some("dev.kindlingai.kindling");
    for (model, dir, tty, systemd, xpc, expected) in [
        (None, None, false, None, None, true),
        (None, None, true, service, None, true),
        (None, None, true, None, launchd, true),
        (None, state, true, None, None, true),
        (None, None, true, None, None, false),
        (Some("demo-model"), state, false, service, None, false),
    ] {
        assert_eq!(
            should_run_as_daemon(model, dir, tty, systemd, xpc),
            expected
        );
    }
}

#[test]
fn parses_subcommands() {
    let parse = |args: &str| {
        Cli::try_parse_from(std::iter::once("kindling").chain(args.split_whitespace()))
            .unwrap()
            .command
    };
    assert!(matches!(parse("run"), Commands::Run { model: None, .. }));

    let command = parse("run demo-recipe hello --max-model-len 4096");
    match command {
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

    assert!(matches!(
        parse("serve ./recipe.toml -d --port 9000 --knobs max_model_len=8192,slots=4"),
        Commands::Serve {
            detach: true,
            port: 9000,
            ..
        }
    ));

    assert!(matches!(
        parse("hw --json"),
        Commands::Doctor { json: true, .. }
    ));

    let command = parse(
        "recipes fetch demo-id --out /tmp/out --history --ref main --repo kindlingai/recipes",
    );
    assert!(matches!(
        command,
        Commands::Recipes {
            action: RecipeCommands::Fetch { history: true, .. }
        }
    ));

    assert!(matches!(
        parse("models hf-token status"),
        Commands::Models {
            action: ModelCommands::HfToken {
                action: HfTokenCommands::Status { .. }
            }
        }
    ));

    for args in ["status --json", "ps --json"] {
        assert!(matches!(parse(args), Commands::Status { json: true, .. }));
    }

    assert!(matches!(
        parse("system daemon run --state-dir /tmp/s"),
        Commands::System {
            action: SystemCommands::Daemon {
                action: DaemonCommands::Run { .. }
            }
        }
    ));

    // Hidden top-level compatibility alias for existing systemd/launchd/Windows services.
    assert!(matches!(
        parse("daemon run --state-dir /tmp/s"),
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

    assert!(matches!(
        parse("auth login --device --portal https://app.kindlingai.dev"),
        Commands::Auth {
            action: AuthCommands::Login {
                device: true,
                token: None,
                ..
            }
        }
    ));

    assert!(matches!(
        parse("auth whoami --json"),
        Commands::Auth {
            action: AuthCommands::Whoami { json: true, .. }
        }
    ));

    assert!(matches!(
        parse("auth logout --all"),
        Commands::Auth {
            action: AuthCommands::Logout { all: true, .. }
        }
    ));

    assert!(matches!(
        parse("auth link --adopt --name my-box --state-dir /tmp/s"),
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

    assert!(matches!(
        parse("auth unlink --state-dir /tmp/s"),
        Commands::Auth {
            action: AuthCommands::Unlink { .. }
        }
    ));

    // Hidden top-level compatibility aliases for installers/Portal UI.
    assert!(matches!(
        parse("link --adopt"),
        Commands::Link(LinkArgs { adopt: true, .. })
    ));
    assert!(matches!(parse("unlink"), Commands::Unlink { .. }));
    assert!(matches!(
        parse("components status"),
        Commands::Components {
            action: ComponentCommands::Status { .. }
        }
    ));

    assert!(matches!(
        parse("system mesh init --bind 127.0.0.1"),
        Commands::System {
            action: SystemCommands::Mesh {
                action: MeshCommands::Init { .. }
            }
        }
    ));

    assert!(matches!(
        parse("system mentat status --json"),
        Commands::System {
            action: SystemCommands::Mesh {
                action: MeshCommands::Status { json: true, .. }
            }
        }
    ));

    assert!(matches!(
        parse("system mesh router up"),
        Commands::System {
            action: SystemCommands::Mesh {
                action: MeshCommands::Router {
                    action: MeshRouterCommands::Up { .. }
                }
            }
        }
    ));

    assert!(matches!(
        parse("system loader peers --json"),
        Commands::System {
            action: SystemCommands::Loader {
                action: LoaderCommands::Peers { json: true, .. }
            }
        }
    ));

    assert!(matches!(
        parse("system components status --json"),
        Commands::System {
            action: SystemCommands::Components {
                action: ComponentCommands::Status { json: true, .. }
            }
        }
    ));

    assert!(matches!(
        parse("bench ./recipe.toml --lanes 1,2 --json --out /tmp/out.json"),
        Commands::Bench(_)
    ));

    assert!(matches!(
        parse("recipes bench --url http://127.0.0.1:8080/v1 --model demo --probe-only"),
        Commands::Recipes {
            action: RecipeCommands::Bench(_)
        }
    ));

    let command = parse(
        "system loader up --no-p2p --p2p-seed --p2p-rate 50M --p2p-seed-rate 10M --p2p-port-map --p2p-port 6881",
    );
    assert!(matches!(
        command,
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

    assert!(matches!(
        parse("models pull demo --variant bit300 --no-p2p --p2p-seed"),
        Commands::Models {
            action: ModelCommands::Pull {
                variant: Some(_),
                no_p2p: true,
                p2p_seed: true,
                ..
            }
        }
    ));

    assert!(matches!(
        parse("run demo --no-p2p"),
        Commands::Run {
            launch: LaunchArgs {
                no_p2p: true,
                p2p_seed: false,
                ..
            },
            ..
        }
    ));

    assert!(matches!(
        parse("serve demo --variant bit300 --budget-gb 12 --p2p-seed"),
        Commands::Serve {
            variant: Some(_),
            budget_gb: Some(12),
            launch: LaunchArgs {
                no_p2p: false,
                p2p_seed: true,
                ..
            },
            ..
        }
    ));
}

// The file holds Unix. Windows adds hidden `daemon supervise`.
#[cfg(unix)]
#[test]
fn cli_json_current() {
    let fix = "run `cargo run -p kindling-app --bin kindling -- --cli-json > crates/kindling-app/cli.json`";
    let got = cli_json::render(&Cli::command());
    assert_eq!(got, include_str!("../../cli.json"), "{fix}");
}

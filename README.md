# kindling

`kindling` is the CLI and local inference host daemon for running `tesserax` models on Linux and macOS machines.

It supervises local inference processes, exposes an OpenAI-compatible HTTP proxy, enforces GPU and unified-memory headroom limits, validates recipe files against an explicit allowlist, manages signed runtime components, and optionally links a host to Kindling Portal.

## Commands

| Command | Purpose |
|---|---|
| `kindling run` | Start the foreground daemon service. |
| `kindling login` | Link this machine through the Portal device code flow. |
| `kindling status` | Show the running daemon status and active model instances. |
| `kindling logs [target] [-n N] [-f]` | Show or follow daemon and model instance logs. |
| `kindling logout` | Remove local machine credentials and desired state. |
| `kindling hf-token` | Store a Hugging Face token from stdin at mode `0600`. |
| `kindling check-recipe <file>` | Validate a recipe TOML file against the daemon allowlist. |
| `kindling uninstall [--purge]` | Stop and remove the OS service, binary symlink, and optional state directory. |
| `kindling version` | Print the `kindling` and bundled `tesserax` versions. |

Pass `--state-dir <path>` on state-dependent commands to override the default state directory.

## Install

Install with Homebrew on macOS (Apple Silicon) or Linux:

```sh
brew trust kindlingai/tap   # required on Homebrew 7+ for third-party taps
brew install kindlingai/tap/kindling
```

Prebuilt release tarballs for `linux-x64`, `linux-arm64`, and `darwin-arm64` are published on the [GitHub Releases](https://github.com/kindlingai/cli/releases) page.

## Build and test

Requirements: Rust stable toolchain (edition 2024).

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

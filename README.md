# kindling

`kindling` is the CLI and local inference host daemon for running `tesserax` models on Linux and macOS machines.

It supervises local inference processes, exposes an OpenAI-compatible HTTP proxy, enforces GPU and unified-memory headroom limits, validates recipe files against an explicit allowlist, manages signed runtime components, and optionally links a host to Kindling Portal.

## Commands

| Command | Purpose |
|---|---|
| `kindling run` | Start the foreground daemon service. |
| `kindling campfire` | Watch for encoding work on the foreground GPU. |
| `kindling campfire encode --job JOB` | Encode available slots for one job, then exit. Add `--watch` to stay online. |
| `kindling campfire status` | Show contributor and runner status. |
| `kindling campfire donate on` | Enable idle donation on a standalone daemon. Use `off` to stop. |
| `kindling login` | Sign in with your Kindling account. |
| `kindling status` | Show the running daemon status and active model instances. |
| `kindling logs [target] [-n N] [-f]` | Show or follow daemon and model instance logs. |
| `kindling logout` | Remove local machine credentials and desired state. |
| `kindling hf-token` | Store a Hugging Face token from stdin at mode `0600`. |
| `kindling check-recipe <file>` | Validate a recipe TOML file against the daemon allowlist. |
| `kindling uninstall [--purge]` | Stop and remove the OS service, binary symlink, and optional state directory. |
| `kindling version` | Print the `kindling` and bundled `tesserax` versions. |

Pass `--state-dir <path>` on state-dependent commands to override the default state directory.

## Speech routing

Use `/v1/realtime?model=<name>` for streaming transcription. If only one streaming model is running, you can omit `model`. The proxy balances connections across its replicas. Models with a diarizer also accept `POST /v1/diarize`.

`POST /v1/audio/transcriptions` still accepts files on streaming models. When the request omits `model`, the proxy prefers a single file-only model if one is running.

To run streaming recognition, a text model and speech synthesis in one `tesserax` process, follow [docs/live.md](docs/live.md).

## Install

Install with Homebrew on macOS (Apple Silicon) or Linux:

```sh
brew trust kindlingai/tap   # required on Homebrew 7+ for third-party taps
brew install kindlingai/tap/kindling
```

Prebuilt release tarballs for `linux-x64`, `linux-arm64`, and `darwin-arm64` are published on the [GitHub Releases](https://github.com/kindlingai/cli/releases) page.

## Contribute to Campfire

On Linux with a supported GPU or an Apple Silicon Mac, run:

```sh
kindling login
kindling campfire
```

For a headless worker, use `kindling campfire --key-file /path/to/key` with a Campfire key file (mode `0600`). Stop the foreground worker with Ctrl-C. Stop any previous worker before switching.

Each launch checks the signed stable channels for `exlr8enc` and `model-loader`. A network failure during the channel check allows an installed copy. Restart a watcher to pick up new releases. `--encoder-version` pins a version, and `--exlr8enc` selects a local binary. Portal-managed donation keeps its assigned encoder version.

The encoder talks directly to Campfire. A separate loopback-only model-loader root caches ranges of the pinned checkpoints from `/api/jobs`. The default `--cache-gb 20` budget is split between the root and the encoder. Foreground and idle workers share layer Hessians under `<state>/campfire/shared-hess`.

For a fleet, point foreground workers at a trusted model-loader **root** with a catalog of the active repositories and their revisions:

```sh
HF_ENDPOINT=http://root:7762/hf kindling campfire --shared-hess-cache /mnt/campfire/hess
```

This skips the local root. Configure gated access on the root. Workers keep their Hugging Face credentials off the mirror. A shared mount is optional.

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

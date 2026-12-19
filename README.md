# kindling

`kindling` is the CLI and local inference host daemon for running `tesserax` models on Linux and macOS machines.

It supervises local inference processes, exposes an OpenAI-compatible HTTP proxy, enforces GPU and unified-memory headroom limits, validates recipe files against an explicit allowlist, manages signed runtime components, and optionally links a host to Kindling Portal.

## Commands

| Command | Purpose |
|---|---|
| `kindling run <model> [prompt]` | Run a model interactively or one-shot. |
| `kindling serve <model> [-d]` | Serve a model over an OpenAI-compatible HTTP API (foreground or detached). |
| `kindling status` (`ps`) | Show daemon status and active model instances. |
| `kindling stop [target\|--all]` | Stop one or all running model instances. |
| `kindling logs [target] [-n N] [-f]` | Show or follow daemon and model instance logs. |
| `kindling recipes check <path>` | Validate a recipe TOML file or directory against the daemon allowlist. |
| `kindling models hf-token set` | Store a Hugging Face token (masked interactive prompt or piped stdin) at mode `0600`. |
| `kindling models pull <target>` | Pre-fetch model weights (`--no-p2p` disables peer-to-peer downloads; `--p2p-seed` opts in to seeding). |
| `kindling auth login` | Sign in to your Kindling account. Use `--device` for a device code. |
| `kindling auth whoami` | Show the signed-in user, Campfire handle, and machine link status. Use `--json` for scripts. |
| `kindling auth logout` | Sign out and remove CLI credentials. Add `--machine` or `--all` to also unlink this machine. |
| `kindling auth link` | Link this machine to Kindling Portal. Use `kindling auth unlink` to return to standalone mode. |
| `kindling campfire` | Watch for encoding work on the foreground GPU. |
| `kindling campfire encode --job JOB` | Encode available slots for one job, then exit. Add `--watch` to stay online. |
| `kindling campfire status` | Show contributor and runner status. |
| `kindling campfire donate on` | Enable idle donation on a standalone daemon. Use `off` to stop. |
| `kindling doctor` (`hw`) | Inspect hardware, GPU backend, components, and daemon health. |
| `kindling system <components\|daemon\|mesh\|loader>` | Manage signed runtime components, daemon process, LAN mesh, and model-loader. |
| `kindling uninstall [--purge]` | Stop and remove the OS service, binary symlink, and optional state directory. |
| `kindling version` | Print the `kindling` and bundled `tesserax` versions. |

Pass `--state-dir <path>` on state-dependent commands to override the default state directory.

## Peer-to-peer downloads

Peer-to-peer weight downloads are enabled by default for public models, and seeding verified files back to the public network is opt-in (off by default). Gated and private models never use peer-to-peer distribution.

- Pass `--no-p2p` to `kindling run`, `kindling serve`, `kindling models pull`, or `kindling system loader up` to disable peer-to-peer downloads (sets `TESSERA_NO_P2P=1` for `tesserax` or `--no-p2p` for `model-loader`).
- Pass `--p2p-seed` to opt in to seeding verified peer-to-peer files (sets `TESSERA_P2P_SEED=1` for `tesserax` or `--p2p-seed` for `model-loader`).
- For `kindling system loader up`, optional bandwidth and port controls are available via `--p2p-rate <RATE>`, `--p2p-seed-rate <RATE>`, `--p2p-port-map`, and `--p2p-port <PORT>`.
- In standalone mode, `p2p` and `p2p_seed` can also be persisted under `[settings]` in `<state>/local.toml`.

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

The [GitHub releases](https://github.com/kindlingai/cli/releases) include slim archives for Linux x64 and arm64, Apple Silicon and Windows x64. Ordinary installs use stable. Choose one install method. The two Homebrew formulas install the same command and conflict.

| Route | Stable | Canary |
| --- | --- | --- |
| Shell | `curl -fsSL https://app.kindlingai.dev/install \| sh` | `curl -fsSL https://app.kindlingai.dev/install \| sh -s -- --channel canary` |
| PowerShell | `irm https://app.kindlingai.dev/install.ps1 \| iex` | `& ([scriptblock]::Create((irm https://app.kindlingai.dev/install.ps1))) -Channel canary` |
| npm | `npm i -g kindlingai` or `npm i -g @kindlingai/cli` | `npm i -g kindlingai@canary` or `npm i -g @kindlingai/cli@canary` |
| Homebrew | `brew install kindlingai/tap/kindling` | `brew install kindlingai/tap/kindling-canary` |

Switch from npm `next` by installing `@canary` explicitly. New candidates leave `next` untouched. Candidates use final versions, so exact versions and matching semver ranges can resolve them before promotion. Use `latest` for the approved npm default. Installer channel flags select this install only.

### Release operations

Release Please allocates versions. Use `fix(deps):`, `deps:` or `build:` for release-relevant dependency changes. Only new, verified bot PRs limited to release metadata enter auto-merge under branch rules. Existing held PRs stay manual. Keep `cli-release` restricted to `main`. For all four platform packages and both launchers, configure [npm trusted publishing](https://docs.npmjs.com/trusted-publishers/#managing-dist-tags-with-trusted-publishing) for `kindlingai/cli` and environment `cli-release`: allow publish and dist-tag for `npm-publish.yml`, and dist-tag only for `promote.yml`.

1. `release` tests the protected tag, builds once, seals `cli-candidate.json` and `SHA256SUMS`, then publishes a non-latest prerelease. Retry failed jobs to reuse sealed bytes. A release owner can resume an empty draft by tag from `main`.
2. `npm-publish` packs all six tarballs once and stages signed downloads (including Tesserax on Unix for older clients). Four platform jobs publish to `canary` in parallel. Both launchers publish in parallel only after all four platform tarballs pass readback. The canary formula, fresh installs and readbacks gate `cli-canary.json`. Retry failed jobs to reuse the preflighted tarballs, or run `npm-publish` on `main` with the same `X.Y.Z`.
3. Review the candidate commit, checksums and canary run. A release owner runs **Promote CLI** on `main` with `X.Y.Z`. It checks the prior stable and current canary, advances existing npm versions (platforms first), Homebrew and signed downloads, checks installs, then switches GitHub latest. No rebuild or version edit.

The registries cannot switch atomically. If promotion stops, pause new releases and rerun Promote for that version. It accepts an already completed destination only with matching bytes. For conflicting content, mark the release body `WITHDRAWN` and issue a higher patch. Never replace an asset or rerun an old stable-writing workflow.

## Contribute to Campfire

On Linux with a supported GPU or an Apple Silicon Mac, run:

```sh
kindling auth login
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
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --locked -p kindling-app --bin kindling
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

<!-- crate table -->
<table>
<tr><th>Folder</th><th>Crate</th><th>Description</th></tr>
<tr><td colspan="3"><a href="crates"><b>crates/</b></a></td></tr>
<tr><td>&emsp;<a href="crates/kindling-app">kindling-app/</a></td><td>kindling-app</td><td>CLI dispatch, authentication and Campfire hardware runs for Kindling</td></tr>
<tr><td>&emsp;<a href="crates/kindling-commands">kindling-commands/</a></td><td>kindling-commands</td><td>Local control, diagnostics and maintenance commands for Kindling</td></tr>
<tr><td>&emsp;<a href="crates/kindling-components">kindling-components/</a></td><td>kindling-components</td><td>Engine components, networking and service processes for Kindling</td></tr>
<tr><td>&emsp;<a href="crates/kindling-core">kindling-core/</a></td><td>kindling-core</td><td>Host capabilities, recipes, protocol types and local state for Kindling</td></tr>
<tr><td>&emsp;<a href="crates/kindling-daemon">kindling-daemon/</a></td><td>kindling-daemon</td><td>Portal linking, state synchronization and request routing for Kindling</td></tr>
<tr><td>&emsp;<a href="crates/kindling-runtime">kindling-runtime/</a></td><td>kindling-runtime</td><td>Workload scheduling, supervision and resource management for Kindling</td></tr>
<tr><td>&emsp;<a href="crates/kindling-testkit">kindling-testkit/</a></td><td>kindling-testkit</td><td>Shared helpers for Kindling integration tests</td></tr>
<tr><td>&emsp;<a href="crates/kindling-testkit-commands">kindling-testkit-commands/</a></td><td>kindling-testkit-commands</td><td>Control, recipe and update fixtures for Kindling commands</td></tr>
<tr><td>&emsp;<a href="crates/kindling-testkit-core">kindling-testkit-core/</a></td><td>kindling-testkit-core</td><td>Recipe and host fixtures for Kindling core</td></tr>
<tr><td>&emsp;<a href="crates/kindling-testkit-processes">kindling-testkit-processes/</a></td><td>kindling-testkit-processes</td><td>Stand-in executables for Kindling process tests</td></tr>
<tr><td>&emsp;<a href="crates/kindling-testkit-proxy">kindling-testkit-proxy/</a></td><td>kindling-testkit-proxy</td><td>Fake upstreams for Kindling proxy and metrics tests</td></tr>
</table>

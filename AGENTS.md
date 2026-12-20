# Agent notes

## Engine vocabulary

- Workloads, routes, generation routes, backends, and the `[serve]`/`[weights.extra]` keys a shared recipe may set come from the installed engine's `tesserax --cli-json`, read at runtime through `kindling_core::surface` (from `kindlingai/kindling-common`). The repo does not keep a copy of that output: do not commit one. With no engine to ask there are no routes and no recipe key is allowed, unless `KINDLING_TESSERA_CLI_JSON` names a `cli.json` file.
- Hand-written lists of those names are rejected: `scripts/check-workload-literals.sh` fails CI on a literal holding three or more workload names outside tests. Tests read the latest Tessera release's `cli.json` from `target/tessera-cli.json`; run `scripts/tessera-cli-json.sh` once before `cargo test --workspace`.
- Recipe value rules follow Tessera (`frontend/recipe/src/lib.rs`). Shared vectors live in `crates/kindling-app/tests/recipe_vectors/` (the portal and the public lint run them); `crates/kindling-app/tests/recipe_vectors/managed.txt` lists the bad vectors only the cli and portal reject.

Build the CLI with `cargo build --release --locked -p kindling-app --bin kindling`. Shared library crates live in `kindlingai/kindling-common`.

## Checks

- Run `tools/stickler.sh lint --base origin/main` before pushing.
- A command or flag change needs `cargo run -p kindling-app --bin kindling -- --cli-json > crates/kindling-app/cli.json`.
- PRs touching CI, lint rules, fixtures, the CLI surface, release keys, the toolchain or docs get `needs-human-review`. A maintainer removes it after review.

# Agent notes

## Engine vocabulary

- Workloads, routes, generation routes, backends, and the `[serve]`/`[weights.extra]` keys a shared recipe may set come from Tessera's `tesserax --cli-json`: at runtime from the installed engine (routes and recipe keys alike), and only when no engine answers from `schema/tessera/cli.json` (pinned to `schema/tessera/VERSION`, checked by `scripts/tessera-cli-json.sh --check`). Read them through `src/surface.rs`.
- Hand-written lists of those names are rejected: `scripts/check-workload-literals.sh` fails CI on a literal holding three or more workload names outside tests. To pick up a new engine route or serve key, run `scripts/tessera-cli-json.sh --update <version>`.
- Recipe value rules follow Tessera (`frontend/recipe/src/lib.rs`). Shared vectors live in `tests/recipe_vectors/` (the portal and the public lint run them); `tests/recipe_vectors/managed.txt` lists the bad vectors only the cli and portal reject.

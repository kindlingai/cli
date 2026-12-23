# Internals

Rules and specs that do not map to single lines of code. Source comments point here.

## daemon: disk recovery

An uncached `fetch` requires `disk_bytes` plus 5 GiB free. If `disk_bytes` is zero, the size
is unknown, and only the live check during `fetch` can stop it with `DiskFull`.

Even if writing `desired.json` fails (for example, with `ENOSPC`), the daemon applies the
desired state. Remote stops, loader teardown and `remove_weights` can free space and
bring the node back into service.

## donate: gate

`DonateGate` decides when a donation encoder may run, from the hours window, duty cycle, idleness,
memory, a GPU listen and the sticky failure states. It spawns nothing. It outputs a `DonateState`
and keeps the file `<dir>/busy` present whenever the encoder must pause.
`DonateManager` drives the gate around a local child process. The Kubernetes node agent drives it
alone with `DonateGate::tick`.

`tick` is one evaluation for an encoder run by someone else. On `Allow` it removes the busy file and
reports `Encoding`. A paused encoder is never stopped, so a long pause shows as `Waiting`.

## downloads: pinned PC downloads

Pinned Hugging Face downloads for a single PC. Pins arrive in `desired.downloads`. Each one is
fetched with `tesserax fetch` into the same managed cache
(`<state>/recipes/hf/<owner>/<name>/<revision>`) that instance launches use, so a launch of a
downloaded revision reuses the files. Nothing here needs the model-loader, a peer or a second cache.
`tesserax` reads the Hugging Face token from the local `hf_token` file; the token never leaves the
machine.

## guard: admission check

The daemon never runs `tesserax size` and never resizes a recipe. Before `fetch`:

- Nothing else is active: start the model.
- Another model is active: refuse with `NoFit` when the declared need (`budget_bytes`) is larger
  than free memory. The message has both numbers. A need of 0 is unknown and starts.

The watchdog is the safety net: it reads real memory and stops the newest model when it runs low.

A hard limit comes from a person, with `--budget-gb`. It is stored as `memory_limit_bytes` in
`local.toml` and becomes `TESSERA_MEMORY` and, on a Linux system install, `memory.max` (limit plus
2 GiB). A Portal budget is a declared need, so a linked machine sets neither.

### Live free memory

| Machine | Effective free |
|---|---|
| Shared host memory, not Metal | `min(device_free, host_available)`; `host_available` if `device_free` is unknown |
| Shared host memory, Metal | `device_free`, else `host_available` |
| Discrete GPU | `device_free`, else `device_memory` |

Two cases do not use that reading alone:

- Another model is still fetching or loading. Its memory is not taken yet, so free memory is at
  most the device memory less the declared needs of all active models.
- Metal: `tesserax machine` clamps `device_free_gb` to `host_available_gb`. That omits reclaimable
  macOS file cache and purgeable pages. Device memory less the declared needs stands in for it.
  Switch to the probe once it reports unclamped free memory.

### Effective headroom

On Apple Silicon Metal, `device_memory_bytes` (`recommendedMaxWorkingSetSize`) already excludes the
memory macOS reserves (`host_memory_bytes - device_memory_bytes`). That built-in reserve is
subtracted from the configured headroom so it is not counted twice.

## guard: fetch progress lines

`parse_fetch_progress_line` reads a live download total, and done bytes if present, from a
`tesserax fetch` stdout or stderr line:

- progress bar (`Event::amount()`): `download <repo> 0.0 B/24.2 GB 0%`
- byte lines: `download <repo>: 24159191040 bytes` or `download <repo> 0/24159191040 bytes`
- key-value: `download <repo> total_bytes=24159191040` or `total=24159191040`
- JSON: `{"repo":"owner/name","done":0,"total":24159191040}`

Nested file steps (`download owner/repo > file.safetensors ...`) are ignored.

## guard: low-memory watchdog

The threshold applies to `host_available_bytes()`.

- CUDA/ROCm, or no machine probe: `headroom / 2`.
- Apple Silicon Metal: macOS keeps reclaimable file cache in RAM and already reserves
  `host_memory_bytes - device_memory_bytes` outside Metal's working set, so the threshold is
  `effective headroom / 2`, with a 512 MiB emergency floor, capped by `headroom / 2`. A headroom of
  0 therefore still disables eviction.

Every 2 s the loop reads available memory. After 3 consecutive samples below the threshold it stops
the donation encoder if one is running, and only otherwise evicts the most recently started active
instance.

## loader: on-demand requests

`ensure_empty_selection` writes `wanted = []` to `selection.toml` under `loader_dir`.
With that empty selection, `model-loader` serves only on-demand requests. Otherwise
it eagerly mirrors every repository in `catalog.toml`.

## recipe: formats

Desired state carries a recipe as `recipe_toml`, `recipe_json` (one-variant `model.json` text, with a TOML
`[profile]` already applied) or both. The daemon, which sends `recipe_json: true` in `/sync`, takes
the text and profile from `kindling_core::recipe::pick_recipe` for the installed tesserax: JSON from
0.8.20 on, which keeps a stated KV size, TOML before. The JSON-only instance on an older engine
fails as `unsupported_tesserax`. The chosen text goes to `<instance dir>/model.json` or `recipe.toml`,
and the other file is removed, because tesserax reads `recipe.toml` first. `--profile` is passed for TOML only.

A running instance never restarts because a recipe moved between formats (`same_spec` in
`supervisor/fetch.rs`): a format stated on one side only does not differ from the other. A changed text
in a format both sides state, or a changed `start_seq`, restarts it. Tune jobs pick the same way,
ask `tesserax tune` for `overlay.json` when the job has `recipe_json`, and post its text as
`overlay_json`. Local instances (`local.toml`, the control socket, link adoption) keep both texts, so an
engine rollback still has the TOML.

## recipe: serve values

A shared recipe may set `[serve].key` only if the key is in Tessera's `REMOTE_ALLOW` or
`REMOTE_CHECKED`. Both come from the installed engine's `tesserax --cli-json` at runtime (pinned
`cli.json` fallback; see `crates/kindling-core/src/surface.rs`).

Value rules, as in Tessera's `safe_serve_entry` (`frontend/recipe/src/lib.rs`):

- `draft` is `false` or `"auto"`.
- `vision_path` is `false`, `"auto"`, `"off"` or `"none"`.
- `kv_store` is `false`, or a string or array of strings that each pass `is_safe_kv_store` (below).
- The live knobs (`asr_*`, `tts_*`, `live_tts_ahead_ms`) follow Tessera's `live::knob`.

The cli also type-checks values that Tessera only rejects when `serve` starts: `reads`,
`read_threads`, the boolean flags, `bounded_kv*`, `moe`, `sums`, `sum_wire` and `classes`. Those bad
vectors are listed in `crates/kindling-app/tests/recipe_vectors/managed.txt`.

## recipe: KV store values

One `--kv-store` value must keep KV in host memory, as Tessera's `safe_kv_store` decides with
`KvConfig::parse` (`engine/ir/kv/src/spec.rs`). It is either `off` or `none` alone, or `;`-separated
entries that are:

- `ram:` or `mem:` tiers with `size` (required), `keep`, `name`, `persist=off`,
  `spare_ram_cache=off` and `spare_ram_floor`; or
- `cache:<name>,kind=spare_ram[,floor=<size>]` definitions.

A RAM tier cannot attach a spare-RAM cache (`cache=` or `spare_ram_cache=on`). `ssd:`, `remote:` and
`@file` are rejected.

## recipe: bounded KV values

Mirrors `tessera/frontend/serve/src/task/bounded/mod.rs::parse`: `off`, `none`, `full`, `code`, or
`merge`, `streaming` or `stream` with optional `:S,M,W,H`. Each dimension is a non-negative base-10
integer <= `u32::MAX` and a multiple of 64, their sum fits in `u32`, `S`, `W` and `H` are non-zero,
and `M` is non-zero for `merge`.

## surface: engine cli.json

`tesserax --cli-json` is Tessera's machine-readable surface. Tessera owns what `crates/kindling-core/src/surface.rs`
exposes: the HTTP routes of each workload, the routes that generate text, and the `[serve]` and
`[weights.extra]` keys a shared recipe may set. The cli asks the installed engine
(`machine::read_engine_surface`) and ships no copy of the answer. A process with no engine to ask
(the operator, tests) names a `cli.json` file in `KINDLING_TESSERA_CLI_JSON`; without one there are
no routes and no recipe key is allowed. Do not copy these lists anywhere else in the cli.

## tests: public recipes

`crates/kindling-commands/tests/public_recipes_test.rs` covers the CLI as a consumer of the public recipes repository:
`index.v2.json` entries, version gating, model listing and lookup, plus local `recipe.toml` profile validation.
The fixture repository follows the v2 layout (`index.v2.json` plus `<model>/model.json`) and runs offline
through a local-directory origin. Opt-in corpus check, for a checkout or a generated copy of the public tree:
`RECIPES_DIR=<tree> cargo test --locked -p kindling-commands --test public_recipes_test -- --ignored`.

## v2 daemon requests

Daemon and foreground `serve` both resolve v2 recipes on unified-memory and discrete-GPU
machines. `TESSERA_MEMORY` is set for the pick only with `--budget-gb`, at the lower of the budget
and live free memory. It caps selection room without altering hardware class.

Foreground `serve`, `run` and `bench` run `tesserax size` to print a warning. A large or failed
estimate never stops a start.

One engine call supplies the recipe, knobs and declared need to store. When clients cannot write
the daemon's recipe cache, they resolve recipes into their own cache.

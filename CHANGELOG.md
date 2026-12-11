# Changelog

## [0.3.4](https://github.com/kindlingai/cli/compare/v0.3.3...v0.3.4) (2026-12-11)


### Features

* **signing:** add FIPS 204 ML-DSA-87 verification and key rotation ([#25](https://github.com/kindlingai/cli/issues/25)) ([a1bb856](https://github.com/kindlingai/cli/commit/a1bb856e9546423611be26f892646ad40f409120))


### Bug Fixes

* **cli:** measure SSE first token for throughput/TTFT, add weights-dir reuse, and gate doctor memlock on RDMA ([#23](https://github.com/kindlingai/cli/issues/23)) ([8b3b6e3](https://github.com/kindlingai/cli/commit/8b3b6e351a1490f88b891fb784687e156301e939))

## [0.3.3](https://github.com/kindlingai/cli/compare/v0.3.2...v0.3.3) (2026-12-11)


### Features

* **cli:** decoupled tesserax component auto-updates ([#20](https://github.com/kindlingai/cli/issues/20)) ([848597a](https://github.com/kindlingai/cli/commit/848597ad0b5a4eeaa97b7ac2224e8517cf402ff9))

## 0.3.2 (2026-12-10)

* Add signed `realmark` component support, `kindling bench`, and latest channel resolution.

## 0.3.1 (2026-12-10)

* Lower unified-memory default and minimum system reserve to 2 GiB.
* Send `install_origin = "self_managed"` and log non-2xx sync response bodies.
* Resolve default `model-loader` and `mentat` component versions from signed `stable.json` channel pointers (fallback `0.2.1` / `0.28.0`).
* Probe `/usr/local/bin/nvidia-smi` and `/run/current-system/sw/bin/nvidia-smi` in addition to `/usr/bin/nvidia-smi` for CUDA idle detection in containers.

## 0.3.0 (2026-12-10)

* Unified `kindling` CLI with standalone serve, recipes, models, mesh, loader, and Campfire commands.
* Split per-platform npm publishing and signed R2 release pipeline.

## 0.2.0 (2026-12-10)

* Initial public release of the `kindling` CLI and local inference daemon.
* Supervises `tesserax` inference instances, OpenAI-compatible HTTP proxy, memory watchdog, signed component downloads, LAN model weight fan-out (`model-loader`), and optional idle quantization donation.

# Changelog

## [0.8.7](https://github.com/kindlingai/cli/compare/v0.8.6...v0.8.7) (2027-01-01)


### Bug Fixes

* **recipes:** bump kindling-common to v0.1.6 for moe=tp&lt;n&gt;+&lt;m&gt; ([#201](https://github.com/kindlingai/cli/issues/201)) ([bacc0f6](https://github.com/kindlingai/cli/commit/bacc0f64a13b87ac632fa1a6b16076aa2a238aff))

## [0.8.6](https://github.com/kindlingai/cli/compare/v0.8.5...v0.8.6) (2026-12-23)


### Features

* **recipes:** read and store recipes as JSON ([#199](https://github.com/kindlingai/cli/issues/199)) ([eebe85c](https://github.com/kindlingai/cli/commit/eebe85c9ecbf653079cd81ca2a4c7d85544ed5f3))

## [0.8.5](https://github.com/kindlingai/cli/compare/v0.8.4...v0.8.5) (2026-12-23)


### Features

* **recipes:** accept git recipe addresses ([#197](https://github.com/kindlingai/cli/issues/197)) ([d37e213](https://github.com/kindlingai/cli/commit/d37e213ea0156806cfbe82a62272608b3b2f327d))

## [0.8.4](https://github.com/kindlingai/cli/compare/v0.8.3...v0.8.4) (2026-12-23)


### Features

* **runtime:** start models without a memory estimate ([#195](https://github.com/kindlingai/cli/issues/195)) ([4422a61](https://github.com/kindlingai/cli/commit/4422a61ff91ede52361341b8fca09e65fd5585d9))

## [0.8.3](https://github.com/kindlingai/cli/compare/v0.8.2...v0.8.3) (2026-12-21)


### Bug Fixes

* **runtime:** skip TESSERA_MEMORY cap on fixed-shape non-LLM workloads ([#193](https://github.com/kindlingai/cli/issues/193)) ([26ec398](https://github.com/kindlingai/cli/commit/26ec3980f9a93b5328e2104057327a6ac8884045))

## [0.8.2](https://github.com/kindlingai/cli/compare/v0.8.1...v0.8.2) (2026-12-21)


### Bug Fixes

* **components:** route system component operations through control.sock ([#189](https://github.com/kindlingai/cli/issues/189)) ([6486d30](https://github.com/kindlingai/cli/commit/6486d30a2b8324baa1434e65bba88adcf4760ec2))

## [0.8.1](https://github.com/kindlingai/cli/compare/v0.8.0...v0.8.1) (2026-12-21)


### Bug Fixes

* **v2:** bump engine floor to 0.8.14, persist min_tesserax, and use RAII temp dirs ([#186](https://github.com/kindlingai/cli/issues/186)) ([16f81dc](https://github.com/kindlingai/cli/commit/16f81dc6aaca7698a869be79c3c7d642c7d2d74d))

## [0.8.0](https://github.com/kindlingai/cli/compare/v0.7.8...v0.8.0) (2026-12-20)


### ⚠ BREAKING CHANGES

* **recipes:** complete Recipes v2 support and drop v1 index fallback ([#183](https://github.com/kindlingai/cli/issues/183))

### Features

* **recipes:** complete Recipes v2 support and drop v1 index fallback ([#183](https://github.com/kindlingai/cli/issues/183)) ([ec0451a](https://github.com/kindlingai/cli/commit/ec0451a126353366de00e83962f7850765ee974a))


### Bug Fixes

* **recipes:** harden v2 security, admission budgets, and command parity ([#185](https://github.com/kindlingai/cli/issues/185)) ([062eb61](https://github.com/kindlingai/cli/commit/062eb616a8afc0528f210796a4c3f3ae3b9dfe5b))

## [0.7.8](https://github.com/kindlingai/cli/compare/v0.7.7...v0.7.8) (2026-12-19)


### Bug Fixes

* restore the kindling-app crate dropped by the 0.7.7 release PR ([#171](https://github.com/kindlingai/cli/issues/171)) ([fb6176c](https://github.com/kindlingai/cli/commit/fb6176c26e296dd31e5e81e34b94132c47268e03))

## [0.7.7](https://github.com/kindlingai/cli/compare/v0.7.6...v0.7.7) (2026-12-19)


### Bug Fixes

* **cli:** resolve schema 2 recipes when the state dir is not writable ([#167](https://github.com/kindlingai/cli/issues/167)) ([fa7d6a6](https://github.com/kindlingai/cli/commit/fa7d6a6b3cec488e030bfc036ef018375021ac3e))

## [0.7.6](https://github.com/kindlingai/cli/compare/v0.7.5...v0.7.6) (2026-12-19)


### Features

* **cli:** add local consent and sync types for GPU lending ([#141](https://github.com/kindlingai/cli/issues/141)) ([34237e4](https://github.com/kindlingai/cli/commit/34237e4709bf65bc869e2c70fce35909564ff5e4))
* **cli:** evict GPU lending sessions when host memory runs low ([#146](https://github.com/kindlingai/cli/issues/146)) ([d1df860](https://github.com/kindlingai/cli/commit/d1df86002e1ab96774acc78560316b70961f618f))
* **cli:** run and evict GPU lending sessions from desired state ([#143](https://github.com/kindlingai/cli/issues/143)) ([095dbe7](https://github.com/kindlingai/cli/commit/095dbe79945f3d76064f81d8ada7e8defc6f8b03))
* **cli:** run, inspect and list schema 2 recipes through the engine ([#156](https://github.com/kindlingai/cli/issues/156)) ([3a46076](https://github.com/kindlingai/cli/commit/3a4607613793896446bea82d1847292528ffc9cf))
* **cli:** serve schema 2 recipes through the daemon ([#161](https://github.com/kindlingai/cli/issues/161)) ([f0b4aa2](https://github.com/kindlingai/cli/commit/f0b4aa28e0191adfeb0b7c62d434d59e89008ea6))
* **cli:** tunnel GPU lending sessions over outbound websockets ([#144](https://github.com/kindlingai/cli/issues/144)) ([bfd0eaa](https://github.com/kindlingai/cli/commit/bfd0eaabbd0d25991aa0af0350beb1c236c37c01))
* **lend:** let the tunnel dial a given address ([#157](https://github.com/kindlingai/cli/issues/157)) ([3aebe5c](https://github.com/kindlingai/cli/commit/3aebe5c673e744e20d7afaee627274ca50cda22b))


### Bug Fixes

* **cli:** hand unsaved desired state to the applier ([#155](https://github.com/kindlingai/cli/issues/155)) ([500ad42](https://github.com/kindlingai/cli/commit/500ad42568185c840adef291daf313ab6bfdb0ca))
* **cli:** keep syncing while desired state applies ([#152](https://github.com/kindlingai/cli/issues/152)) ([56206cb](https://github.com/kindlingai/cli/commit/56206cb210d9cb67b6f8aa004eba5daa591cd127))
* restore public API used by the Kubernetes operator ([#162](https://github.com/kindlingai/cli/issues/162)) ([1754814](https://github.com/kindlingai/cli/commit/1754814597ee2b066167c454b5ee29bd4f6c1978))
* start model-loader on demand and report a full disk as disk_full ([#154](https://github.com/kindlingai/cli/issues/154)) ([0427c6e](https://github.com/kindlingai/cli/commit/0427c6e4c9e4598b0a56b1c93d4c6dc7865ac28c))

## [0.7.5](https://github.com/kindlingai/cli/compare/v0.7.4...v0.7.5) (2026-12-19)


### Features

* **cli:** read engine vocabulary from tesserax --cli-json ([#131](https://github.com/kindlingai/cli/issues/131)) ([9fe6acc](https://github.com/kindlingai/cli/commit/9fe6acc75eff8fa66ec5ab72b654e0650db56995))

## [0.7.4](https://github.com/kindlingai/cli/compare/v0.7.3...v0.7.4) (2026-12-18)


### Features

* **cli:** add peer-to-peer weight distribution controls and recipe plumbing ([#129](https://github.com/kindlingai/cli/issues/129)) ([5cdd230](https://github.com/kindlingai/cli/commit/5cdd230e7490ed203bd7463f1c9896ce1b7ed9ea))

## [0.7.3](https://github.com/kindlingai/cli/compare/v0.7.2...v0.7.3) (2026-12-18)


### Features

* **recipe:** allow weights.extra.dense_overlay ([#127](https://github.com/kindlingai/cli/issues/127)) ([ebdb7c9](https://github.com/kindlingai/cli/commit/ebdb7c9e40fbb094bc34b6fe0d53cd5644a1628b))

## [0.7.2](https://github.com/kindlingai/cli/compare/v0.7.1...v0.7.2) (2026-12-16)


### Features

* **proxy:** add sticky sessions and prompt-cache-aware routing ([#124](https://github.com/kindlingai/cli/issues/124)) ([70165de](https://github.com/kindlingai/cli/commit/70165de27808fa1443fc920996485eb302a0c71c))
* **proxy:** add upstream retries, replica failover, and passive health cooldowns ([#123](https://github.com/kindlingai/cli/issues/123)) ([8f877ee](https://github.com/kindlingai/cli/commit/8f877ee1aeda2e8eb272ffefb7a7d2b6b05967da))
* **proxy:** make multipart request body limit configurable ([#121](https://github.com/kindlingai/cli/issues/121)) ([2bdde26](https://github.com/kindlingai/cli/commit/2bdde26638f15abf73465ea10d797fd9991dc5ce))
* **sync:** report cached prompt tokens and live GPU/CPU utilization ([#120](https://github.com/kindlingai/cli/issues/120)) ([3212d15](https://github.com/kindlingai/cli/commit/3212d15dacccf3a83597534893648ebfd8ef49fd))

## [0.7.1](https://github.com/kindlingai/cli/compare/v0.7.0...v0.7.1) (2026-12-16)


### Bug Fixes

* **ci:** keep downloaded release dist out of checkout workspace and pack scoped npm dirs ([#116](https://github.com/kindlingai/cli/issues/116)) ([227f2d3](https://github.com/kindlingai/cli/commit/227f2d39d8b228bd7bf6109dc703a86d67b191b6))
* **ci:** run npm pack inside each staged package dir ([#118](https://github.com/kindlingai/cli/issues/118)) ([62e10eb](https://github.com/kindlingai/cli/commit/62e10eb088ec6830782099cb7f6c8f1eec6d999f))

## [0.7.0](https://github.com/kindlingai/cli/compare/v0.6.2...v0.7.0) (2026-12-16)


### ⚠ BREAKING CHANGES

* **cli:** group system services under system, move link/unlink under auth, and unify status/ps ([#114](https://github.com/kindlingai/cli/issues/114))

### Features

* **cli:** group system services under system, move link/unlink under auth, and unify status/ps ([#114](https://github.com/kindlingai/cli/issues/114)) ([036a1bb](https://github.com/kindlingai/cli/commit/036a1bbd2291297971922a1b0b2a2b282da04a7b))

## [0.6.2](https://github.com/kindlingai/cli/compare/v0.6.1...v0.6.2) (2026-12-15)


### Features

* **daemon:** run Portal-dispatched tesserax tune with live WS streaming and optional GPU quiescing ([#107](https://github.com/kindlingai/cli/issues/107)) ([1f1e554](https://github.com/kindlingai/cli/commit/1f1e55429e190c415df63cfe3cf02b0f9ae0ccba))
* **proxy:** accept open workloads and route dynamically via model card routes ([#111](https://github.com/kindlingai/cli/issues/111)) ([e05f16f](https://github.com/kindlingai/cli/commit/e05f16ff1af75954aa212e204b8d450c6832b2ef))

## [0.6.1](https://github.com/kindlingai/cli/compare/v0.6.0...v0.6.1) (2026-12-15)


### Features

* **cli:** mask interactive hf-token input and route via control.sock ([#110](https://github.com/kindlingai/cli/issues/110)) ([d9b6dbf](https://github.com/kindlingai/cli/commit/d9b6dbfab80d275f63fa200c5dd49ea41adbebaa))


### Bug Fixes

* **ci:** simplify CLI canary release and promote workflows ([#108](https://github.com/kindlingai/cli/issues/108)) ([75dc371](https://github.com/kindlingai/cli/commit/75dc37188c3e6ce12d96dd2e3ecf015ef2f70bb5))

## [0.6.0](https://github.com/kindlingai/cli/compare/v0.5.0...v0.6.0) (2026-12-15)


### ⚠ BREAKING CHANGES

* **cli:** remove top-level check-recipe and hf-token aliases ([#105](https://github.com/kindlingai/cli/issues/105))

### Features

* **cli:** remove top-level check-recipe and hf-token aliases ([#105](https://github.com/kindlingai/cli/issues/105)) ([b5687f0](https://github.com/kindlingai/cli/commit/b5687f01e348bafb9874e767ab7a6ed17ac3e8a0))

## [0.5.0](https://github.com/kindlingai/cli/compare/v0.4.11...v0.5.0) (2026-12-15)


### ⚠ BREAKING CHANGES

* **cli:** group login, logout and whoami under auth ([#103](https://github.com/kindlingai/cli/issues/103))

### Features

* **cli:** group login, logout and whoami under auth ([#103](https://github.com/kindlingai/cli/issues/103)) ([2a44c61](https://github.com/kindlingai/cli/commit/2a44c61d0858fa3279ca5baf186501a6e087dea0))

## [0.4.11](https://github.com/kindlingai/cli/compare/v0.4.10...v0.4.11) (2026-12-15)


### Bug Fixes

* **serve:** run foreground models from a writable state dir ([#101](https://github.com/kindlingai/cli/issues/101)) ([31ee197](https://github.com/kindlingai/cli/commit/31ee1977ea9f542adb3f93dccf70c5a8b42c7d15))

## [0.4.10](https://github.com/kindlingai/cli/compare/v0.4.9...v0.4.10) (2026-12-15)


### Bug Fixes

* **cli:** bump default TESSERAX_VERSION to 0.8.0 ([#98](https://github.com/kindlingai/cli/issues/98)) ([32117cc](https://github.com/kindlingai/cli/commit/32117cc182e0ef53ca61671f1fc32898e0d51b0c))

## [0.4.9](https://github.com/kindlingai/cli/compare/v0.4.8...v0.4.9) (2026-12-14)


### Features

* **proxy:** support decide workload and /v1/systemone routing ([#95](https://github.com/kindlingai/cli/issues/95)) ([cac4537](https://github.com/kindlingai/cli/commit/cac4537b926da1681316d628120e60b3bfdc50c3))

## [0.4.8](https://github.com/kindlingai/cli/compare/v0.4.7...v0.4.8) (2026-12-14)


### Features

* **metrics:** report aggregate realtime sessions and voice latency ([#83](https://github.com/kindlingai/cli/issues/83)) ([4b0db98](https://github.com/kindlingai/cli/commit/4b0db9881772f9b1326a394773d081f94d3e4b91))
* **serve:** validate and launch single-host Live Voice recipes ([#86](https://github.com/kindlingai/cli/issues/86)) ([c425a18](https://github.com/kindlingai/cli/commit/c425a183e232554ced98a81356e10b795b60c50a))


### Bug Fixes

* **proxy:** select conversation and speech models by capability ([#84](https://github.com/kindlingai/cli/issues/84)) ([4364bea](https://github.com/kindlingai/cli/commit/4364bea34422f9da10b964c894d8a7123dd344f4))

## [0.4.7](https://github.com/kindlingai/cli/compare/v0.4.6...v0.4.7) (2026-12-14)


### Features

* pin and manage local model revisions independently of serving ([#80](https://github.com/kindlingai/cli/issues/80)) ([ac404f5](https://github.com/kindlingai/cli/commit/ac404f58df2dd2d72bc4a0e57bbaacb3e36c84be))

## [0.4.6](https://github.com/kindlingai/cli/compare/v0.4.5...v0.4.6) (2026-12-13)


### Bug Fixes

* **cli:** bump default TESSERAX_VERSION to 0.7.6 ([#78](https://github.com/kindlingai/cli/issues/78)) ([3a0fd37](https://github.com/kindlingai/cli/commit/3a0fd373e5bd8bb21bd6909f19645b0c2ae6e7c2))

## [0.4.5](https://github.com/kindlingai/cli/compare/v0.4.4...v0.4.5) (2026-12-13)


### Features

* **cli:** add detect workload, /v1/detect routing, recipe weights.file/classes, and host CPU backend ([#71](https://github.com/kindlingai/cli/issues/71)) ([9182955](https://github.com/kindlingai/cli/commit/91829559c616ae943588feb5a9516e8efb3be3c4))


### Bug Fixes

* **cli:** explain where to find logs without a systemd journal ([#76](https://github.com/kindlingai/cli/issues/76)) ([4d6fd94](https://github.com/kindlingai/cli/commit/4d6fd94c9dc7e85f04b021fbb18883773c7945e8))
* **cli:** reject non-loopback binds for standalone serve -d ([#74](https://github.com/kindlingai/cli/issues/74)) ([194ea49](https://github.com/kindlingai/cli/commit/194ea49ea129cc677717dea339cefb67d508de2e))
* **cli:** show crashes in ps during retry backoff ([#75](https://github.com/kindlingai/cli/issues/75)) ([7fd4dc8](https://github.com/kindlingai/cli/commit/7fd4dc843fa3e89ecea000786ec3f02a632d3cb3))
* serialize supervisor reconciliation through instance admission ([#73](https://github.com/kindlingai/cli/issues/73)) ([d3158a2](https://github.com/kindlingai/cli/commit/d3158a2dccb985c871e8f83d17647918c978f52c))

## [0.4.4](https://github.com/kindlingai/cli/compare/v0.4.3...v0.4.4) (2026-12-13)


### Bug Fixes

* forward realtime WebSocket requests in origin form ([#69](https://github.com/kindlingai/cli/issues/69)) ([400cbf2](https://github.com/kindlingai/cli/commit/400cbf2638cf31fed299ef2a3b36e13ac6bf23b4))

## [0.4.3](https://github.com/kindlingai/cli/compare/v0.4.2...v0.4.3) (2026-12-13)


### Features

* route streaming transcription and speaker diarization by model ([#67](https://github.com/kindlingai/cli/issues/67)) ([b0c9796](https://github.com/kindlingai/cli/commit/b0c97964edb070c840871f7190f2501cd899a69f))

## [0.4.2](https://github.com/kindlingai/cli/compare/v0.4.1...v0.4.2) (2026-12-12)


### Features

* **cli:** send managed recipe profiles and reasoning defaults ([#65](https://github.com/kindlingai/cli/issues/65)) ([ffea864](https://github.com/kindlingai/cli/commit/ffea864fe39d36157d8bcae62228afc9b9f0e198))

## [0.4.1](https://github.com/kindlingai/cli/compare/v0.4.0...v0.4.1) (2026-12-12)


### Bug Fixes

* **cli:** preserve recipe settings and check memory before serving ([#63](https://github.com/kindlingai/cli/issues/63)) ([0895c7e](https://github.com/kindlingai/cli/commit/0895c7ebb29db03e28ef2e4cadcd7232e1035a0d))

## [0.4.0](https://github.com/kindlingai/cli/compare/v0.3.6...v0.4.0) (2026-12-12)


### Features

* share proxy routing, metrics, donate gate and engine arguments ([#59](https://github.com/kindlingai/cli/issues/59)) ([680f599](https://github.com/kindlingai/cli/commit/680f5991f8302fc3d30dfef5b8b957b1bdd749ca))


### Bug Fixes

* **windows:** allow clean PowerShell profiles to link ([#60](https://github.com/kindlingai/cli/issues/60)) ([5f038f0](https://github.com/kindlingai/cli/commit/5f038f0127789502bfcd2b6f066b84b6a765431b))

## [0.3.6](https://github.com/kindlingai/cli/compare/v0.3.5...v0.3.6) (2026-12-12)


### Bug Fixes

* keep Windows system linking and CLI updates administrator-safe ([#56](https://github.com/kindlingai/cli/issues/56)) ([1b4a924](https://github.com/kindlingai/cli/commit/1b4a92453266cf0dd34396ca1481e2dc91083b4d))
* **windows:** pin Tesserax 0.7.2, model-loader 0.2.2 and Mentat 0.29.0 ([#55](https://github.com/kindlingai/cli/issues/55)) ([14f313a](https://github.com/kindlingai/cli/commit/14f313a05338bb5a5c813f34b565ab58d804e0ce))

## [0.3.5](https://github.com/kindlingai/cli/compare/v0.3.4...v0.3.5) (2026-12-12)


### Features

* **campfire:** manage weight loading and refresh signed components at launch ([#53](https://github.com/kindlingai/cli/issues/53)) ([4ab125b](https://github.com/kindlingai/cli/commit/4ab125bda020920867039a7c4de97a3beaefec23))
* **windows:** add cross-platform path and process helpers ([#33](https://github.com/kindlingai/cli/issues/33)) ([0b163ec](https://github.com/kindlingai/cli/commit/0b163ec5a0cb87d43737cf38c8d81b0ad3179981))
* **windows:** add Windows state dirs, install-mode detection and platform key ([#40](https://github.com/kindlingai/cli/issues/40)) ([9680163](https://github.com/kindlingai/cli/commit/9680163de37edceb7e3e287995dcdeb9be0c31fd))
* **windows:** add windows-x64 to r2_release.py ([#27](https://github.com/kindlingai/cli/issues/27)) ([3437f5b](https://github.com/kindlingai/cli/commit/3437f5b958196869b9e43e5c38f2893878b1b6ee))
* **windows:** browser open, python default, campfire gate, no SIGTERM ([#32](https://github.com/kindlingai/cli/issues/32)) ([81d7ac4](https://github.com/kindlingai/cli/commit/81d7ac45046a2f45a932250a17ef6692bca26d37))
* **windows:** daemon supervise loop, process helpers at call sites ([#43](https://github.com/kindlingai/cli/issues/43)) ([a52ce3c](https://github.com/kindlingai/cli/commit/a52ce3cbe234e91dab0c6c48b468f2e91d7e607f))
* **windows:** enumerate network interfaces via sysinfo ([#30](https://github.com/kindlingai/cli/issues/30)) ([afc6714](https://github.com/kindlingai/cli/commit/afc6714b7f87834c425cbb1f007a627123abfc2f))
* **windows:** gate Unix-only hw_runner, doctor linger and token mode ([#35](https://github.com/kindlingai/cli/issues/35)) ([9594e72](https://github.com/kindlingai/cli/commit/9594e72b82c886e95785ef0bd9c082bee4b225ea))
* **windows:** host probes for hostname, disk space and CUDA backend ([#31](https://github.com/kindlingai/cli/issues/31)) ([723ad91](https://github.com/kindlingai/cli/commit/723ad91799d6929164ba73cad6fa7fa2df836d11))
* **windows:** lock components with std File::lock ([#49](https://github.com/kindlingai/cli/issues/49)) ([1be5c67](https://github.com/kindlingai/cli/commit/1be5c67e4a4701f80ae1bd17d35e854a1c33b561))
* **windows:** model-loader local API over loopback TCP with bearer token ([#46](https://github.com/kindlingai/cli/issues/46)) ([7bd7eb2](https://github.com/kindlingai/cli/commit/7bd7eb25cb9462814c81b9a4aa6eb0923a53f22d))
* **windows:** portable executable checks, binary names and pid handling in mentat and loader ([#45](https://github.com/kindlingai/cli/issues/45)) ([621a90f](https://github.com/kindlingai/cli/commit/621a90f4ad8bdf3247b21aa84b371542277efb79))
* **windows:** preserve the base environment for standalone mesh and loader processes ([#48](https://github.com/kindlingai/cli/issues/48)) ([2b5c980](https://github.com/kindlingai/cli/commit/2b5c9809164c0a16bcff26faabe5abdecc5075f2))
* **windows:** serve and reach the control channel through a named pipe ([#50](https://github.com/kindlingai/cli/issues/50)) ([e0256f0](https://github.com/kindlingai/cli/commit/e0256f0d5f0fbee34b2e7cbad9214eae10bcacaf))
* **windows:** shared child base environment ([#36](https://github.com/kindlingai/cli/issues/36)) ([d3039a2](https://github.com/kindlingai/cli/commit/d3039a2655c0b83abce5ad4b910aa1a42712552f))
* **windows:** stage and launch the win32-x64 npm package ([#29](https://github.com/kindlingai/cli/issues/29)) ([5884653](https://github.com/kindlingai/cli/commit/58846534979e6338386d3ad2815aed341b497ccb))
* **windows:** stop supervised children through osproc ([#42](https://github.com/kindlingai/cli/issues/42)) ([5d5df33](https://github.com/kindlingai/cli/commit/5d5df330780897ee8f91e8375c2c91a9828864d8))
* **windows:** uninstall plan for Windows ([#28](https://github.com/kindlingai/cli/issues/28)) ([b33cf78](https://github.com/kindlingai/cli/commit/b33cf78f7e4a4fafde9198914e3c82b5f3fcf16e))
* **windows:** use portable helpers for modes, links and binary names ([#41](https://github.com/kindlingai/cli/issues/41)) ([9f4e4f7](https://github.com/kindlingai/cli/commit/9f4e4f7ebc96993101983278a35ce173a2b0b9d4))


### Bug Fixes

* **windows:** compile the bench SIGTERM variant only on Unix ([#47](https://github.com/kindlingai/cli/issues/47)) ([01f92ce](https://github.com/kindlingai/cli/commit/01f92ce3459ce3ccfc5befff73bb50710162b23d))
* **windows:** hw_runner second SIGTERM wait compiles on Windows ([#44](https://github.com/kindlingai/cli/issues/44)) ([ac7f9ff](https://github.com/kindlingai/cli/commit/ac7f9ffd31d51b88a301144024c88693ebe3e7fd))
* **windows:** reserve enough stack for the CLI dispatcher ([#52](https://github.com/kindlingai/cli/issues/52)) ([2bce7a3](https://github.com/kindlingai/cli/commit/2bce7a3d7a954ed1efa822b769c798dd13064a6a))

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

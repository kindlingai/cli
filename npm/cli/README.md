# @kindlingai/cli

`kindling` is the CLI and local inference host daemon for running `tesserax` models on Linux and macOS machines.

## Install

```sh
npm install -g @kindlingai/cli
```

You can also install the unscoped alias package:

```sh
npm install -g kindlingai
```

Or run without a global install:

```sh
npx @kindlingai/cli --version
```

## Supported platforms

- macOS Apple Silicon (`darwin-arm64`)
- Linux x86_64 (`linux-x64`, static musl binary for glibc and musl hosts)
- Linux ARM64 (`linux-arm64`, static musl binary for glibc and musl hosts)
- Windows x64 (`win32-x64`)

Set `KINDLING_BIN=/path/to/kindling` to run a specific local binary.

## Source and license

Source code lives at [github.com/kindlingai/cli](https://github.com/kindlingai/cli). Dual-licensed under MIT or Apache-2.0.

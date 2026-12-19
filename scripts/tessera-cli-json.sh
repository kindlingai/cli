#!/usr/bin/env bash
# Downloads the latest Tessera release's `cli.json` to target/tessera-cli.json for the tests and
# scripts/check-workload-literals.sh. The cli itself asks the installed engine and ships no copy.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo="${TESSERA_REPO:-kindlingai/tessera}"
mkdir -p "$root/target"
curl -fsSL --retry 3 --retry-all-errors -o "$root/target/tessera-cli.json" \
  "https://github.com/$repo/releases/latest/download/cli.json"
echo "wrote target/tessera-cli.json"

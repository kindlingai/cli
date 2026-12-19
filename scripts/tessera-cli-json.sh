#!/usr/bin/env bash
# Keeps schema/tessera/cli.json byte-identical to the `cli.json` asset of the Tessera release
# named in schema/tessera/VERSION. The cli reads serve keys, `[weights.extra]` keys and the
# fallback route table from that file, so it is the only place those lists live.
#
#   scripts/tessera-cli-json.sh --check            # CI: fail when the pinned copy is stale
#   scripts/tessera-cli-json.sh --update [X.Y.Z]   # re-pin (optionally to a new version)
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
dir="$root/schema/tessera"
repo="${TESSERA_REPO:-kindlingai/tessera}"

mode="${1:-}"
case "$mode" in
  --check | --update) ;;
  *)
    echo "usage: $0 --check | --update [version]" >&2
    exit 2
    ;;
esac

if [[ "$mode" == "--update" && -n "${2:-}" ]]; then
  printf '%s\n' "${2#v}" >"$dir/VERSION"
fi
version="$(tr -d '[:space:]' <"$dir/VERSION")"
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "schema/tessera/VERSION must be X.Y.Z, got '$version'" >&2
  exit 1
fi

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
url="https://github.com/$repo/releases/download/v$version/cli.json"
curl -fsSL --retry 3 --retry-all-errors -o "$tmp" "$url"

if [[ "$mode" == "--update" ]]; then
  cp "$tmp" "$dir/cli.json"
  echo "pinned $url"
  exit 0
fi

if ! cmp -s "$tmp" "$dir/cli.json"; then
  echo "schema/tessera/cli.json differs from $url" >&2
  echo "run: scripts/tessera-cli-json.sh --update" >&2
  diff <(jq -S . "$tmp") <(jq -S . "$dir/cli.json") >&2 || true
  exit 1
fi
echo "schema/tessera/cli.json matches tessera v$version"

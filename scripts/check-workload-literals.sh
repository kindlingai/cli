#!/usr/bin/env bash
# Fails when non-test code spells out three or more Tessera workload names in one literal:
# on one line, inside one `[...]`, or on three consecutive lines. The workload names come from
# target/tessera-cli.json (scripts/tessera-cli-json.sh). Read them from `crate::surface` instead of copying them.
# `*_test.rs` files and everything from a `#[cfg(test)]` line on are skipped.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

names="$(jq -r '[.routes[].workload | select(. != null)] | unique | join("|")' target/tessera-cli.json)"
if [[ -z "$names" ]]; then
  echo "no workloads in target/tessera-cli.json" >&2
  exit 1
fi
w="\"(?:$names)\""
patterns=(
  "(?:${w}[^\n]*){3}"
  "\[[^\[\]]*${w}[^\[\]]*${w}[^\[\]]*${w}[^\[\]]*\]"
  "(?:^[^\n]*${w}[^\n]*\n){3}"
)

status=0
while IFS= read -r file; do
  body="$(awk '/^[[:space:]]*#\[cfg\(test\)\]/ { exit } { print }' "$file")"
  for pattern in "${patterns[@]}"; do
    if hits="$(printf '%s\n' "$body" | rg -n -U --pcre2 "$pattern")"; then
      echo "$file: literal with three or more workload names:" >&2
      printf '%s\n' "$hits" | sed 's/^/  /' >&2
      status=1
    fi
  done
done < <(git ls-files 'src/*.rs' 'crates/*/src/*.rs' 'build.rs' ':!*_test.rs')

if [[ "$status" -ne 0 ]]; then
  echo "Workloads come from tesserax --cli-json (crate::surface); do not hand-list them." >&2
fi
exit "$status"

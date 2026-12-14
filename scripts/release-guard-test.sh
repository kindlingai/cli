#!/usr/bin/env bash
# Offline checks for scripts/release-guard.sh (fake `gh`, throwaway git repo).
set -euo pipefail

guard="$(cd "$(dirname "$0")" && pwd)/release-guard.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

mkdir "$tmp/bin"
cat > "$tmp/bin/gh" <<'EOF'
#!/bin/sh
# gh api users/<login> --jq .id
case "$2" in
  users/owner-a) echo 137969418 ;;
  users/owner-b) echo 512240 ;;
  users/writer) echo 42 ;;
  *) exit 1 ;;
esac
EOF
chmod +x "$tmp/bin/gh"
export PATH="$tmp/bin:$PATH"

fail=0
ok() { # ok <name> <cmd...>: must succeed
  local name="$1"; shift
  if ! "$@" >/dev/null 2>&1; then echo "FAIL (expected allow): $name"; fail=1; fi
}
no() { # no <name> <cmd...>: must fail
  local name="$1"; shift
  if "$@" >/dev/null 2>&1; then echo "FAIL (expected deny): $name"; fail=1; fi
}
# shellcheck disable=SC2329 # invoked via ok/no
auth() { # auth <event> <ref> <attempt> <actor>
  EVENT_NAME="$1" GITHUB_REF="$2" RUN_ATTEMPT="$3" TRIGGERING_ACTOR="$4" GITHUB_ACTOR="${5:-$4}" "$guard" authorize
}

ok "push main first attempt" auth push refs/heads/main 1 writer
no "push main rerun by writer" auth push refs/heads/main 2 writer
ok "push main rerun by owner" auth push refs/heads/main 2 owner-a
ok "workflow_run first attempt" auth workflow_run refs/heads/main 1 writer
no "workflow_run rerun by writer" auth workflow_run refs/heads/main 3 writer
no "dispatch by writer" auth workflow_dispatch refs/heads/main 1 writer
ok "dispatch by owner a" auth workflow_dispatch refs/heads/main 1 owner-a
ok "dispatch by owner b" auth workflow_dispatch refs/heads/main 1 owner-b
no "dispatch rerun by another owner" auth workflow_dispatch refs/heads/main 2 owner-b owner-a
no "dispatch by unknown user" auth workflow_dispatch refs/heads/main 1 nobody
no "dispatch from branch" auth workflow_dispatch refs/heads/feature 1 owner-a
no "push of a tag" auth push refs/tags/v1.2.3 1 owner-a
no "pull_request event" auth pull_request refs/heads/main 1 owner-a

cd "$tmp"
git init -q -b main repo
cd repo
git config user.email t@example.invalid
git config user.name t
git config commit.gpgsign false
git config tag.gpgsign false
git commit -q --allow-empty -m one
git tag v1.0.0
git commit -q --allow-empty -m two
main_sha=$(git rev-parse HEAD)
git tag -a v1.1.0 -m annotated
git checkout -q -b side
git commit -q --allow-empty -m side
git tag v9.9.9
git branch v2.0.0 main
git checkout -q main
# The guard compares against origin/main; point a fake remote ref at main.
git update-ref refs/remotes/origin/main main

rslv() { "$guard" resolve "$1"; }

[ "$(rslv v1.0.0)" = "$(git rev-parse "v1.0.0^{commit}")" ] || { echo "FAIL: lightweight tag sha"; fail=1; }
[ "$(rslv v1.1.0)" = "$main_sha" ] || { echo "FAIL: annotated tag must peel to its commit"; fail=1; }
no "tag only on a side branch" rslv v9.9.9
no "branch named like a tag" rslv v2.0.0
no "missing tag" rslv v3.0.0
no "no v prefix" rslv 1.0.0
no "partial semver" rslv v1.0
no "option injection" rslv "v1.0.0 --foo"
no "ref escape" rslv "v1.0.0/../../heads/main"
no "empty tag" rslv ""

if [ "$fail" -eq 0 ]; then echo "release-guard tests passed"; fi
exit "$fail"

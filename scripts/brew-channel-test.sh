#!/usr/bin/env bash
# Offline checks for scripts/brew-channel.sh (local bare tap, fake `brew`, fake release dist).
set -euo pipefail

script="$(cd "$(dirname "$0")" && pwd)/brew-channel.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
unset TAP_TOKEN PREVIOUS
tap="$tmp/tap.git"
export TAP_URL="file://$tap"

git init -q --bare -b main "$tap"
git clone -q "$tap" "$tmp/seed" 2>/dev/null
(
  cd "$tmp/seed"
  git checkout -q -b main
  echo tap > README.md
  git add README.md
  git -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false commit -q -m init
  git push -q origin main
)

sha() { shasum -a 256 "$1" | cut -d' ' -f1; }

mkdist() { # mkdist VERSION [SALT] -> $tmp/dist-VERSION-SALT
  local v=$1 salt=${2:-} d p
  d="$tmp/dist-$v-$salt"
  mkdir -p "$d"
  for p in darwin-arm64 linux-arm64 linux-x64 windows-x64; do
    mkdir "$d/s-$p"
    printf 'binary %s %s %s\n' "$v" "$p" "$salt" > "$d/s-$p/kindling"
    tar -czf "$d/kindling-$v-$p.tar.gz" -C "$d/s-$p" kindling
    rm -r "$d/s-$p"
  done
  (cd "$d" && for p in kindling-*.tar.gz; do echo "$(sha "$p")  $p"; done | LC_ALL=C sort -k2 > SHA256SUMS)
  echo "$d"
}

fail=0
ok() { # ok <name> <cmd...>
  local name="$1"; shift
  if ! "$@" >"$tmp/out" 2>&1; then echo "FAIL (expected success): $name"; sed 's/^/    /' "$tmp/out"; fail=1; fi
}
no() { # no <name> <expected message> <cmd...>
  local name="$1" msg="$2"; shift 2
  if "$@" >"$tmp/out" 2>&1; then echo "FAIL (expected failure): $name"; fail=1
  elif ! grep -Fq -- "$msg" "$tmp/out"; then echo "FAIL ($name): wanted '$msg'"; sed 's/^/    /' "$tmp/out"; fail=1; fi
}
check() { # check <name> <actual> <expected>
  [ "$2" = "$3" ] || { echo "FAIL: $1 (got '$2', want '$3')"; fail=1; }
}

run() { bash "$script" "$@"; }
head_sha() { git --git-dir "$tap" rev-parse main; }
formula_version() { git --git-dir "$tap" show "main:Formula/$1.rb" | sed -n 's/^  version "\(.*\)"$/\1/p'; }
changed_files() { git --git-dir "$tap" diff --name-only "$1" main | tr '\n' ' '; }

d030=$(mkdist 0.3.0)
d031=$(mkdist 0.3.1)
d031x=$(mkdist 0.3.1 other)
d032=$(mkdist 0.3.2)
d032x=$(mkdist 0.3.2 other)

# ---- seed and canary ----
no "no stable without canary" "differs from this candidate" run stable 0.3.0 "$d030"
ok "first canary" run canary 0.3.0 "$d030"
ok "first stable has no previous" run stable 0.3.0 "$d030"
check "stable seeded" "$(formula_version kindling)" 0.3.0
base=$(head_sha)

ok "canary advances" run canary 0.3.1 "$d031"
check "canary moved" "$(formula_version kindling-canary)" 0.3.1
check "stable untouched by canary" "$(formula_version kindling)" 0.3.0
check "only canary changed" "$(changed_files "$base")" "Formula/kindling-canary.rb "

before=$(head_sha)
ok "canary retry is a no-op" run canary 0.3.1 "$d031"
check "canary retry made no commit" "$(head_sha)" "$before"
no "canary downgrade" "downgrade" run canary 0.3.0 "$d030"
no "canary same version, other bytes" "different contents" run canary 0.3.1 "$d031x"
no "canary with stale PREVIOUS" "Stable moved" env PREVIOUS=0.2.0 bash "$script" canary 0.3.2 "$d032"
ok "canary with matching PREVIOUS" env PREVIOUS=0.3.0 bash "$script" canary 0.3.1 "$d031"

# ---- promote only the tested candidate ----
before=$(head_sha)
ok "prepare current candidate" env PREVIOUS=0.3.0 bash "$script" prepare 0.3.1 "$d031"
check "prepare writes nothing" "$(head_sha)" "$before"
no "prepare wrong previous" "expected 0.2.9" env PREVIOUS=0.2.9 bash "$script" prepare 0.3.1 "$d031"
no "prepare without previous" "no stable" run prepare 0.3.1 "$d031"
no "prepare superseded version" "differs from this candidate" env PREVIOUS=0.3.0 bash "$script" prepare 0.2.0 "$(mkdist 0.2.0)"

ok "promote 0.3.1" env PREVIOUS=0.3.0 bash "$script" stable 0.3.1 "$d031"
check "stable promoted" "$(formula_version kindling)" 0.3.1
check "canary untouched by stable" "$(formula_version kindling-canary)" 0.3.1
check "only stable changed" "$(changed_files "$before")" "Formula/kindling.rb "

before=$(head_sha)
ok "stable retry is a no-op" env PREVIOUS=0.3.0 bash "$script" stable 0.3.1 "$d031"
ok "prepare accepts an already promoted candidate" env PREVIOUS=0.3.0 bash "$script" prepare 0.3.1 "$d031"
check "stable retry made no commit" "$(head_sha)" "$before"
no "stable same version, other bytes" "differs from this candidate" env PREVIOUS=0.3.0 bash "$script" stable 0.3.1 "$d031x"
no "stable downgrade" "differs from this candidate" env PREVIOUS=0.3.1 bash "$script" stable 0.3.0 "$d030"
check "rejections wrote nothing" "$(head_sha)" "$before"

# ---- same tested bytes as the canary ----
ok "canary 0.3.2" env PREVIOUS=0.3.1 bash "$script" canary 0.3.2 "$d032"
no "stable over a stale previous" "expected 0.3.0" env PREVIOUS=0.3.0 bash "$script" stable 0.3.2 "$d032"
no "stable bytes differ from canary" "differs from this candidate" env PREVIOUS=0.3.1 bash "$script" stable 0.3.2 "$d032x"

# ---- dist validation ----
bad=$(mkdist 0.3.3)
echo corrupt >> "$bad/kindling-0.3.3-linux-x64.tar.gz"
no "archive differs from SHA256SUMS" "Digest mismatch" env PREVIOUS=0.3.1 bash "$script" prepare 0.3.3 "$bad"
bad=$(mkdist 0.3.4)
sed -i.bak '$d' "$bad/SHA256SUMS"
no "missing SHA256SUMS entry" "exactly the four" env PREVIOUS=0.3.1 bash "$script" prepare 0.3.4 "$bad"
bad=$(mkdist 0.3.5)
echo "$(sha "$bad/SHA256SUMS")  kindling-0.3.5-darwin-arm64-bundled.tar.gz" >> "$bad/SHA256SUMS"
no "bundled archive listed" "Unexpected SHA256SUMS entry" env PREVIOUS=0.3.1 bash "$script" prepare 0.3.5 "$bad"
no "version differs from dist" "Unexpected SHA256SUMS entry" env PREVIOUS=0.3.1 bash "$script" prepare 0.3.9 "$d031"
no "relative dist" "Usage" run prepare 0.3.2 dist
no "bad version" "Usage" run prepare v0.3.2 "$d032"
no "bad previous" "PREVIOUS" env PREVIOUS=latest bash "$script" prepare 0.3.2 "$d032"
no "publish needs a token" "TAP_TOKEN" env -u TAP_URL bash "$script" canary 0.9.0 "$d032"

# ---- render ----
for chan in canary stable; do
  f=$tmp/r-$chan.rb
  git --git-dir "$tap" show "main:Formula/$( [ $chan = canary ] && echo kindling-canary || echo kindling ).rb" > "$f"
done
ruby -c "$tmp/r-canary.rb" >/dev/null && ruby -c "$tmp/r-stable.rb" >/dev/null || { echo "FAIL: formulas do not parse"; fail=1; }
check "stable class" "$(sed -n 's/^class \(.*\) < Formula/\1/p' "$tmp/r-stable.rb")" Kindling
check "canary class" "$(sed -n 's/^class \(.*\) < Formula/\1/p' "$tmp/r-canary.rb")" KindlingCanary
for chan in canary stable; do
  v=$(sed -n 's/^  version "\(.*\)"$/\1/p' "$tmp/r-$chan.rb")
  d="$tmp/dist-$v-"
  for p in darwin-arm64 linux-arm64 linux-x64; do
    want=$(sha "$d/kindling-$v-$p.tar.gz")
    grep -Fq "kindling-#{version}-$p.tar.gz" "$tmp/r-$chan.rb" || { echo "FAIL: $chan url for $p"; fail=1; }
    grep -Fq "sha256 \"$want\"" "$tmp/r-$chan.rb" || { echo "FAIL: $chan digest for $p"; fail=1; }
  done
done
# The two formulas differ only in class, desc, version, digests and the conflicting name.
norm() { sed -e 's/^class .* < Formula/class X < Formula/' -e '/^  desc /d;/^  version /d;/sha256 /d;/conflicts_with/d' "$1"; }
[ "$(norm "$tmp/r-canary.rb")" = "$(norm "$tmp/r-stable.rb")" ] || { echo "FAIL: canary and stable differ beyond the allowed fields"; fail=1; }
grep -Fq 'conflicts_with "kindling-canary"' "$tmp/r-stable.rb" || { echo "FAIL: stable must conflict with canary"; fail=1; }
grep -Fq 'conflicts_with "kindling"' "$tmp/r-canary.rb" || { echo "FAIL: canary must conflict with stable"; fail=1; }
grep -Fq 'run [opt_bin/"kindling", "daemon", "run"]' "$tmp/r-stable.rb" || { echo "FAIL: service run line"; fail=1; }

# ---- push races and failures ----
hook="$tap/hooks/pre-receive"
cat > "$hook" <<'EOF'
#!/bin/bash
# state file: "race" advances main behind the push once, "reject" always rejects.
mode=$(cat "$GIT_DIR/hook-mode" 2>/dev/null || true)
case "$mode" in
  reject) echo "rejected by test hook" >&2; exit 1 ;;
  race)
    echo none > "$GIT_DIR/hook-mode"
    unset GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_QUARANTINE_PATH
    export GIT_INDEX_FILE="$GIT_DIR/hook-index"
    git read-tree main
    git update-index --add --cacheinfo "100644,$(echo stray | git hash-object -w --stdin),STRAY.md"
    c=$(GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@e GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@e git commit-tree "$(git write-tree)" -p main -m race)
    git update-ref refs/heads/main "$c"
    rm -f "$GIT_INDEX_FILE"
    exit 1
    ;;
esac
EOF
chmod +x "$hook"

before=$(head_sha)
echo reject > "$tap/hook-mode"
no "push always rejected" "after 3 attempts" env PREVIOUS=0.3.1 bash "$script" stable 0.3.2 "$d032"
check "failed push changed nothing" "$(head_sha)" "$before"
echo none > "$tap/hook-mode"
ok "retry after the failure" env PREVIOUS=0.3.1 bash "$script" stable 0.3.2 "$d032"
check "retry promoted" "$(formula_version kindling)" 0.3.2

echo race > "$tap/hook-mode"
ok "stale clone restarts" env PREVIOUS=0.3.2 bash "$script" canary 0.6.0 "$(mkdist 0.6.0)"
check "canary after race" "$(formula_version kindling-canary)" 0.6.0
git --git-dir "$tap" cat-file -e main:STRAY.md || { echo "FAIL: raced commit was lost"; fail=1; }

# ---- verify modes with a fake brew ----
mkdir "$tmp/bin" "$tmp/brew-state"
cat > "$tmp/bin/uname" <<'EOF'
#!/bin/sh
[ "$1" = "-s" ] && echo Darwin || exec /usr/bin/uname "$@"
EOF
cat > "$tmp/bin/brew" <<'EOF'
#!/bin/bash
s=$FAKE_BREW_STATE
formula_file() { echo "$s/repo/Formula/${1##*/}.rb"; }
case "$1" in
  tap)
    if [ $# -eq 1 ]; then cat "$s/taps" 2>/dev/null || true; exit 0; fi
    echo kindlingai/tap >> "$s/taps"
    git clone -q --depth 1 "$TAP_URL" "$s/repo" ;;
  trust) echo trust >> "$s/log" ;;
  --repo) echo "$s/repo" ;;
  --prefix)
    mkdir -p "$s/prefix/bin"
    v=${FAKE_BIN_VERSION:-$(sed -n 's/^  version "\(.*\)"$/\1/p' "$(formula_file "$2")")}
    printf '#!/bin/sh\necho "kindling %s"\n' "$v" > "$s/prefix/bin/kindling"
    chmod +x "$s/prefix/bin/kindling"
    echo "$s/prefix" ;;
  info)
    v=$(sed -n 's/^  version "\(.*\)"$/\1/p' "$(formula_file "$3")")
    printf '{"formulae":[{"versions":{"stable":"%s"}}]}\n' "$v" ;;
  install | test | uninstall) echo "$1 $*" >> "$s/log" ;;
  untap) rm -f "$s/taps"; rm -rf "$s/repo"; echo untap >> "$s/log" ;;
  *) exit 1 ;;
esac
EOF
chmod +x "$tmp/bin/uname" "$tmp/bin/brew"
export FAKE_BREW_STATE="$tmp/brew-state"
reset_brew() { rm -rf "$FAKE_BREW_STATE"; mkdir "$FAKE_BREW_STATE"; }
vpath=$PATH
export PATH="$tmp/bin:$vpath"

# Remote state now: canary 0.6.0 (dist 0.6.0), stable 0.3.2.
d060="$tmp/dist-0.6.0-"
reset_brew
ok "verify-canary" env PREVIOUS=0.3.2 bash "$script" verify-canary 0.6.0 "$d060"
grep -q '^install install kindlingai/tap/kindling-canary$' "$FAKE_BREW_STATE/log" || { echo "FAIL: canary was not installed from the tap"; fail=1; }
grep -q '^untap$' "$FAKE_BREW_STATE/log" || { echo "FAIL: verify did not clean up"; fail=1; }
reset_brew
ok "verify-stable" run verify-stable 0.3.2 "$d032"
grep -q 'kindlingai/tap/kindling$' "$FAKE_BREW_STATE/log" || { echo "FAIL: stable was not installed from the tap"; fail=1; }
reset_brew
no "verify-stable on the wrong version" "does not match 0.3.1" run verify-stable 0.3.1 "$d031"
reset_brew
no "verify-canary when stable moved" "Stable moved" env PREVIOUS=0.3.1 bash "$script" verify-canary 0.6.0 "$d060"
reset_brew
no "installed binary reports another version" "expected 0.3.2" env FAKE_BIN_VERSION=9.9.9 bash "$script" verify-stable 0.3.2 "$d032"
grep -q '^untap$' "$FAKE_BREW_STATE/log" || { echo "FAIL: failed verify did not clean up"; fail=1; }
echo kindlingai/tap > "$FAKE_BREW_STATE/taps"
no "already tapped" "clean macOS" run verify-stable 0.3.2 "$d032"
export PATH="$vpath"

if [ "$fail" -eq 0 ]; then echo "brew-channel tests passed"; fi
exit "$fail"

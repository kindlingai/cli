#!/bin/sh
# Usage: scripts/npm-publish-one.sh <package> <pkg-dir>
#
# Publishes a single staged npm package idempotently with either NPM_TOKEN or
# npm Trusted Publishing (OIDC). When DRY_RUN=true, runs `npm publish --dry-run`
# for unpublished versions or `npm pack --dry-run` if the version is already
# published on npm (npm >= 12 rejects `npm publish --dry-run` on existing versions).
# When WAIT_SERVED=true (and DRY_RUN!=true), polls npm until the published
# version metadata and tarball are served.
set -eu

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <package> <pkg-dir>" >&2
  exit 1
fi

pkg="$1"
pkg_dir="$2"
registry="https://registry.npmjs.org"

if [ -z "${VERSION:-}" ]; then
  echo "::error::VERSION is required" >&2
  exit 1
fi

if [ -z "${DIST_TAG:-}" ]; then
  echo "::error::DIST_TAG is required" >&2
  exit 1
fi

dry_run="${DRY_RUN:-false}"
case "$dry_run" in
  true | false) ;;
  *)
    echo "::error::DRY_RUN must be true or false (got: $dry_run)" >&2
    exit 1
    ;;
esac

wait_served="${WAIT_SERVED:-false}"
case "$wait_served" in
  true | false) ;;
  *)
    echo "::error::WAIT_SERVED must be true or false (got: $wait_served)" >&2
    exit 1
    ;;
esac

if [ ! -d "$pkg_dir" ] || [ ! -f "$pkg_dir/package.json" ]; then
  echo "::error::Staged package directory missing package.json: $pkg_dir" >&2
  exit 1
fi

npmrc=""
cleanup() {
  if [ -n "$npmrc" ]; then
    rm -f "$npmrc"
  fi
}
trap cleanup EXIT

has_auth="false"
if [ -n "${NPM_TOKEN:-}" ]; then
  has_auth="true"
  tmp_dir="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
  npmrc="$tmp_dir/npm-publish-$$.npmrc"
  (
    umask 077
    printf 'registry=%s/\n//registry.npmjs.org/:_authToken=%s\n' "$registry" "$NPM_TOKEN" > "$npmrc"
  )
  export NPM_CONFIG_USERCONFIG="$npmrc"
elif [ "${NPM_TRUSTED_PUBLISHING:-}" = "true" ]; then
  has_auth="true"
fi

if [ "$dry_run" != "true" ] && [ "$has_auth" != "true" ]; then
  if [ "${EVENT_NAME:-}" = "release" ]; then
    echo "::notice::Skipping npm publish: configure NPM_TOKEN secret or set repository variable NPM_TRUSTED_PUBLISHING=true."
    exit 0
  fi
  echo "::error::npm publish requires NPM_TOKEN secret or repository variable NPM_TRUSTED_PUBLISHING=true (or run with dry_run=true)."
  exit 1
fi

already_published="false"
if [ "$(npm view "$pkg@$VERSION" version 2>/dev/null || true)" = "$VERSION" ]; then
  already_published="true"
fi

if [ "$already_published" = "true" ]; then
  if [ "$dry_run" = "true" ]; then
    # npm >= 12 rejects `npm publish --dry-run` for an already-published version;
    # validate tarball packing instead.
    echo "$pkg@$VERSION is already published on npm (dry_run=true: validating tarball with npm pack --dry-run)."
    (cd "$pkg_dir" && npm pack --dry-run)
  else
    echo "$pkg@$VERSION is already published on npm, skipping."
  fi
else
  if [ -z "${NPM_TOKEN:-}" ] && [ "${NPM_TRUSTED_PUBLISHING:-}" = "true" ]; then
    # npm Trusted Publishing (OIDC) requires npm >= 11.5.1.
    npm install -g npm@latest
  fi

  set -- --access public --tag "$DIST_TAG"
  if [ "$dry_run" = "true" ]; then
    set -- "$@" --dry-run
  elif [ "${REPO_VISIBILITY:-}" = "public" ]; then
    set -- "$@" --provenance
  fi

  echo "Publishing $pkg@$VERSION (tag=$DIST_TAG, dry_run=$dry_run)..."
  pub_log=$(mktemp)
  if ! (cd "$pkg_dir" && npm publish "$@") 2>&1 | tee "$pub_log"; then
    if grep -qiE 'E409|previously staged version|cannot publish over the previously published versions' "$pub_log"; then
      echo "$pkg@$VERSION is already staged or published on npm; waiting for availability..."
      rm -f "$pub_log"
    else
      rm -f "$pub_log"
      exit 1
    fi
  else
    rm -f "$pub_log"
  fi
fi

if [ "$dry_run" = "true" ] || [ "$wait_served" != "true" ]; then
  exit 0
fi

wait_attempts="${WAIT_ATTEMPTS:-60}"
wait_interval="${WAIT_INTERVAL_SECS:-5}"
short="${pkg#*/}"
tarball_url="$registry/$pkg/-/${short}-${VERSION}.tgz"

attempt=1
while [ "$attempt" -le "$wait_attempts" ]; do
  if [ "$(npm view "$pkg@$VERSION" version 2>/dev/null || true)" = "$VERSION" ] \
    && curl -sfI --max-time 15 -H 'Cache-Control: no-cache' "${tarball_url}?t=$(date +%s)" >/dev/null; then
    echo "$pkg@$VERSION is live on npm."
    exit 0
  fi
  if [ "$attempt" -lt "$wait_attempts" ]; then
    echo "Waiting for $pkg@$VERSION on npm (attempt $attempt/$wait_attempts)..."
    sleep "$wait_interval"
  fi
  attempt=$((attempt + 1))
done

echo "::error::Timed out waiting for $pkg@$VERSION ($tarball_url) to be served by npm."
exit 1

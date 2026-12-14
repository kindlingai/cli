#!/bin/sh
# Usage: scripts/npm-publish-one.sh <package> <pkg-dir>
#
# Publishes one staged package with npm trusted publishing (OIDC).
# When DRY_RUN=true, runs `npm publish --dry-run`
# for unpublished versions or `npm pack --dry-run` if the version is already
# published on npm (npm >= 12 rejects `npm publish --dry-run` on existing versions).
# For live releases, wait for the version metadata and tarball.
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

if [ ! -d "$pkg_dir" ] || [ ! -f "$pkg_dir/package.json" ]; then
  echo "::error::Staged package directory missing package.json: $pkg_dir" >&2
  exit 1
fi

if [ "$dry_run" = false ]; then
  : "${ACTIONS_ID_TOKEN_REQUEST_URL:?npm trusted publishing requires id-token: write}"
  : "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:?Missing GitHub Actions OIDC credentials}"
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
  set -- --access public --tag "$DIST_TAG"
  if [ "$dry_run" = "true" ]; then
    set -- "$@" --dry-run
  elif [ "${REPO_VISIBILITY:-}" = "public" ]; then
    set -- "$@" --provenance
  fi

  echo "Publishing $pkg@$VERSION (tag=$DIST_TAG, dry_run=$dry_run)..."
  rc=0
  output=$(cd "$pkg_dir" && npm publish "$@" 2>&1) || rc=$?
  printf '%s\n' "$output"
  if [ "$rc" -ne 0 ]; then
    if [ "$dry_run" = true ] || ! printf '%s\n' "$output" | grep -qiE 'previously staged version|cannot publish over the previously published versions'; then
      exit "$rc"
    fi
    echo "$pkg@$VERSION is already staged or published on npm; waiting for availability..."
  fi
fi

if [ "$dry_run" = "true" ]; then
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

#!/usr/bin/env bash
# Trust checks for the release and npm-publish workflows.
#
#   release-guard.sh authorize
#     Env: EVENT_NAME GITHUB_REF RUN_ATTEMPT TRIGGERING_ACTOR GH_TOKEN
#          [OWNER_IDS="137969418 512240"]
#     Privileged runs must be on refs/heads/main. Automatic runs (push, workflow_run) are
#     allowed on their first attempt; a manual dispatch or any rerun needs a release owner.
#
#   release-guard.sh resolve <tag>
#     Run inside a full clone. Prints the commit SHA the release tag peels to. The tag must
#     be a plain v<semver> tag ref and its commit must be reachable from MAIN_REF
#     (default refs/remotes/origin/main).
set -euo pipefail

# Org owners allowed to dispatch or rerun release workflows (numeric ids survive renames).
owner_ids="${OWNER_IDS:-137969418 512240}"

die() {
  echo "::error::$*" >&2
  exit 1
}

require_owner() {
  local actor="$1" id owner
  [ -n "$actor" ] || die "No triggering actor."
  id=$(gh api "users/${actor}" --jq .id) || die "Could not look up user id for ${actor}."
  for owner in $owner_ids; do
    [ "$id" = "$owner" ] && return 0
  done
  die "${actor} may not dispatch or rerun release workflows."
}

authorize() {
  [ "${GITHUB_REF:-}" = "refs/heads/main" ] || die "Release workflows run on main only (got: ${GITHUB_REF:-})."
  case "${EVENT_NAME:-}" in
    push | workflow_run)
      if [ "${RUN_ATTEMPT:-1}" != "1" ]; then
        require_owner "${TRIGGERING_ACTOR:-}"
      fi
      ;;
    workflow_dispatch)
      [ "${GITHUB_ACTOR:-}" = "${TRIGGERING_ACTOR:-}" ] || die "Original owner must retry."
      require_owner "${TRIGGERING_ACTOR:-}" ;;
    *) die "Unsupported event for release workflows: ${EVENT_NAME:-}." ;;
  esac
}

resolve() {
  local tag="${1:-}" sha main="${MAIN_REF:-refs/remotes/origin/main}"
  printf '%s' "$tag" | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+([+-][A-Za-z0-9._-]+)?$' \
    || die "Release tag must be v<semver> (got: ${tag})."
  sha=$(git rev-parse --verify -q "refs/tags/${tag}^{commit}") || die "Tag ${tag} does not exist."
  git merge-base --is-ancestor "$sha" "$main" || die "Tag ${tag} (${sha}) is not on main."
  printf '%s\n' "$sha"
}

case "${1:-}" in
  authorize) authorize ;;
  resolve) resolve "${2:-}" ;;
  *) die "Usage: $0 authorize | resolve <tag>" ;;
esac

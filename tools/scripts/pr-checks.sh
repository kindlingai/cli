#!/bin/sh
# Runs pull request checks against live GitHub state: protected and
# big-PR review labels, then pr-gate.sh. The CI gate runs this from
# main, so a PR cannot change the rules it is checked by.
# Needs GH_TOKEN, GITHUB_REPOSITORY and PR.
# Optional: LABEL_FILES (true/false) and REVIEW (lint-* labels).
set -eu

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
status=0

if [ "${LABEL_FILES:-false}" = true ]; then
    gh api --paginate "repos/$GITHUB_REPOSITORY/pulls/$PR/files" >"$tmp/files"
    # Judge old names too, so a rename out of a protected path counts.
    jq -r '.[] | .filename, (.previous_filename // empty)' "$tmp/files" |
        tools/scripts/protected.sh >"$tmp/hits"
    PR="$PR" BIG_PR_LINES=5000 tools/scripts/big-pr.sh <"$tmp/files" >>"$tmp/hits"
    if [ -s "$tmp/hits" ]; then
        cat "$tmp/hits"
        PR="$PR" tools/scripts/protected-label.sh <"$tmp/hits" || status=1
    fi
fi

if ! PR="$PR" REVIEW="${REVIEW:-}" tools/scripts/pr-gate.sh; then
    status=1
fi

exit "$status"

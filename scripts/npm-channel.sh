#!/bin/bash
# Usage: bash scripts/npm-channel.sh MODE VERSION DIST SOURCE
#
# Moves the CLI npm packages through the canary and stable channels using the exact bytes
# staged from the release assets. See npm-channel.mjs for the rules.
#
#   MODE     preflight | canary | verify-canary | prepare | stable | verify-stable | dry-run
#   VERSION  plain X.Y.Z
#   DIST     absolute dir with the release tarballs and SHA256SUMS
#   SOURCE   absolute checkout of the tagged commit (its scripts/npm-stage.mjs stages the packages)
#
# Env: PREVIOUS (prior stable X.Y.Z, required for preflight, prepare and writes), REPO_VISIBILITY,
#      WAIT_ATTEMPTS, WAIT_INTERVAL_SECS. Needs Node 24 and npm 11.21.3. Writes use npm OIDC
#      (id-token: write); NPM_TOKEN is rejected.
set -euo pipefail

if [ "$#" -ne 4 ]; then
  echo "Usage: $0 MODE VERSION DIST SOURCE" >&2
  exit 1
fi

exec node "$(dirname "$0")/npm-channel.mjs" "$@"

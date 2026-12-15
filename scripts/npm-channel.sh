#!/bin/bash
# Usage: bash scripts/npm-channel.sh MODE VERSION DIST SOURCE [PACK_DIR]
#        bash scripts/npm-channel.sh canary VERSION PACK_DIR PACKAGE
#
# Moves the CLI npm packages through the canary and stable channels using the exact bytes
# staged from the release assets. See npm-channel.mjs for the rules.
#
#   MODE     preflight | canary | verify-canary | prepare | stable | verify-stable | dry-run
#   VERSION  plain X.Y.Z
#   DIST     absolute dir with the release tarballs and SHA256SUMS
#   SOURCE   absolute checkout of the tagged commit (its scripts/npm-stage.mjs stages the packages)
#   PACK_DIR  preflight writes tarballs and packages.json here; canary requires the selected
#             package's preflight entry in PACK, passed independently of the artifact.
#
# Env: PREVIOUS (prior stable X.Y.Z, required for preflight, prepare and writes), REPO_VISIBILITY,
#      WAIT_ATTEMPTS, WAIT_INTERVAL_SECS. Needs Node 24 and npm 11.21.3. Writes use npm OIDC
#      (id-token: write); NPM_TOKEN is rejected.
set -euo pipefail

if [[ $# != 4 && ! ( $# == 5 && $1 == preflight ) ]]; then
  echo "Usage: $0 MODE VERSION DIST SOURCE [PACK_DIR] | canary VERSION PACK_DIR PACKAGE" >&2
  exit 1
fi

exec node "$(dirname "$0")/npm-channel.mjs" "$@"

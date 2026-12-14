#!/bin/bash
# Offline test for scripts/npm-channel.sh against a fake npm registry. Needs Node 24.
set -euo pipefail
exec node "$(dirname "$0")/npm-channel-test.mjs"

#!/usr/bin/env bash
# Fails if a copy of the buck2 release pin has drifted from tools/ci/buck2-release.
#
# That file is the single pin: CI (tools/ci/buildbuddy-setup.sh) and the release
# workflow (.github/actions/setup-buck2) read it. tools/cloud-setup.sh cannot --
# the cloud platform copies it to /tmp and runs it before the repo is checked out
# -- so it carries a literal copy, and DEVELOPING.md quotes the release in its
# install command. This keeps both equal to the pin.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

pin="$(tr -d '[:space:]' < tools/ci/buck2-release)"
status=0

cloud="$(sed -n 's/^BUCK2_RELEASE="\([^"]*\)".*/\1/p' tools/cloud-setup.sh)"
if [ "$cloud" != "$pin" ]; then
    echo "error: tools/cloud-setup.sh has BUCK2_RELEASE=\"$cloud\"; tools/ci/buck2-release says $pin"
    status=1
fi
if ! grep -q "gh release download $pin --repo facebook/buck2" DEVELOPING.md; then
    echo "error: DEVELOPING.md's buck2 install command does not download release $pin"
    status=1
fi
exit "$status"

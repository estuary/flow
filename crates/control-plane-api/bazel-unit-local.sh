#!/usr/bin/env bash
set -euo pipefail
# The SDL drift test writes a corrected schema on failure.
cp "$CARGO_MANIFEST_DIR/control-plane-api.graphql" "$TEST_TMPDIR/"
export CARGO_MANIFEST_DIR="$TEST_TMPDIR"
exec tools/bazel/run-libtest.sh "$@"

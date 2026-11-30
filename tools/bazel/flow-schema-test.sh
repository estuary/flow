#!/usr/bin/env bash
set -euo pipefail
"$1" raw json-schema > "$TEST_TMPDIR/flow.schema.json"
diff -u flow.schema.json "$TEST_TMPDIR/flow.schema.json"

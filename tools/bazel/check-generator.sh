#!/usr/bin/env bash
set -euo pipefail

if (( $# == 3 )); then
    # Cargo resolves from its shared registry and Git cache even for --unit-graph.
    export CARGO_HOME="${CARGO_HOME:-$(getent passwd "$(id -u)" | cut -d: -f6)/.cargo}"
    export PATH="$(dirname "$(realpath -s "$2")"):$PATH"
    export RUSTC="$(realpath -s "$3")"
    export CARGO_TARGET_DIR="$TEST_TMPDIR/target"
fi
exec python3 "$1" --check

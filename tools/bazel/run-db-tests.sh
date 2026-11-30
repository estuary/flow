#!/usr/bin/env bash
set -euo pipefail

export PATH="$(dirname "$(realpath -s "$1")"):$PATH"
export SOPS_AGE_KEY
SOPS_AGE_KEY=$(python3 -c 'import tomllib; print(tomllib.load(open(".cargo/config.toml", "rb"))["env"]["SOPS_AGE_KEY"])')
shift
if [[ -n ${FLOW_SERIAL_CASE_FILTERS:-} ]]; then
    # Reserve one worker for cases that reset the same database.
    mapfile -t serial <<< "$FLOW_SERIAL_CASE_FILTERS"
    FLOW_LIBTEST_JOBS=1 tools/bazel/run-libtest.sh "$1" "${serial[@]}" >"$TEST_TMPDIR/serial.log" 2>&1 &
    serial_pid=$!
    status=0
    FLOW_LIBTEST_JOBS=$((FLOW_LIBTEST_JOBS - 1)) tools/bazel/run-libtest.sh "$@" "${serial[@]/#/--skip=}" || status=1
    wait "$serial_pid" || status=1
    cat "$TEST_TMPDIR/serial.log"
    exit "$status"
fi
exec tools/bazel/run-libtest.sh "$@"

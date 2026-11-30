#!/usr/bin/env bash
set -euo pipefail

# Match nextest's process isolation and default four 30-second timeout periods.
harness=$1
shift
inventory=$("$harness" --list "$@")
if [[ -n ${TEST_SHARD_STATUS_FILE:-} ]]; then
    touch "$TEST_SHARD_STATUS_FILE"
fi
ordinal=0
cases=()
while IFS= read -r line; do
    [[ $line == *': test' ]] || continue
    # Libtest lists cases in name order. Every shard sees the same inventory.
    if (( ordinal++ % ${TEST_TOTAL_SHARDS:-1} != ${TEST_SHARD_INDEX:-0} )); then
        continue
    fi
    cases+=("${line%: test}")
done <<< "$inventory"

run=(timeout --kill-after=10s 120s "$harness" --exact)
if (( ${FLOW_LIBTEST_JOBS:-1} > 1 && ${#cases[@]} )); then
    # Keep each process's output together when several cases share one fixture.
    exec parallel --plain --jobs "$FLOW_LIBTEST_JOBS" --quote "${run[@]}" ::: "${cases[@]}"
fi
status=0
for name in "${cases[@]}"; do
    if "${run[@]}" "$name"; then
        continue
    else
        result=$?
        echo "$name exited with status $result" >&2
        status=1
    fi
done
exit "$status"

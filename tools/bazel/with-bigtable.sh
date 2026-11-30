#!/usr/bin/env bash
set -euo pipefail

# Docker assigns a free host port. cbt shares the emulator's network namespace
# and uses its loopback port even when sibling tests start another instance.
# The SDK declares these two image volumes. Keep their per-run state ephemeral.
container=$(docker run --rm -d --tmpfs /root/.config --tmpfs /root/.kube -p 127.0.0.1::8086 google/cloud-sdk:latest \
    gcloud beta emulators bigtable start --host-port=0.0.0.0:8086)
trap 'docker rm -fv "$container" >/dev/null' EXIT
port=$(docker port "$container" 8086/tcp)
export FLOW_PORT_BIGTABLE=${port##*:}
for grain in hourly daily monthly; do
    for attempt in {1..30}; do
        if docker exec -e BIGTABLE_EMULATOR_HOST=localhost:8086 "$container" \
            cbt -project estuary-local -instance estuary-local createtable "catalog_stats_$grain" families=f; then
            break
        fi
        if (( attempt == 30 )); then exit 1; fi
        sleep 1
    done
done
"$@"

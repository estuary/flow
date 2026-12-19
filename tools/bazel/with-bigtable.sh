#!/usr/bin/env bash
set -euo pipefail

# Docker assigns a free host port. cbt shares the emulator's network namespace
# and uses its loopback port even when sibling tests start another instance.
# The SDK declares these two image volumes. Keep their per-run state ephemeral.
# Bazel caches results keyed on this script, so pin the image by digest.
image=google/cloud-sdk:594.0.1@sha256:47e19809f65c1b5998c0d998d74b5d438511301003300a84fdcb275cc00fa3a1
container=$(docker run --rm -d --tmpfs /root/.config --tmpfs /root/.kube -p 127.0.0.1::8086 "$image" \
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

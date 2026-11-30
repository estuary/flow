#!/usr/bin/env bash
set -euo pipefail

suite=$1
export PATH="$(dirname "$(realpath -s "$2")"):$PATH"
shift 2
# Bind mounts and connector project discovery need a real directory tree.
# Use a private tag so simultaneous worktrees can exercise different binaries.
work=$(mktemp -d "$TEST_TMPDIR/catalog-XXXXXXXX")
tag="bazel-$(basename "$work" | tr '[:upper:]' '[:lower:]')-$$"
mkdir -p "$work/context/amd64"
images=()
# RocksDB files belong on the test output filesystem. Connectors also bind
# Unix sockets under TMPDIR, which limits the length of the visible path.
scratch=$(mktemp -d "${FLOW_CATALOG_SCRATCH_PARENT:-$TEST_TMPDIR}/flow-XXXXXXXX")
short=$(mktemp -d /tmp/flow-XXXXXXXX)
ln -s "$scratch" "$short/db"
export TMPDIR="$short/db"
cleanup() {
    # Connector shutdown may outlive flowctl on a failed run.
    rm -r -- "$short" "$scratch"
    local containers
    for attempt in {1..15}; do
        containers=$(docker ps -aq --filter "label=io.estuary.catalog-test=$tag")
        [[ -n "$containers" ]] || break
        # --rm containers can already be mid-removal when flowctl exits.
        docker rm -f $containers >/dev/null 2>&1 || true
        sleep 1
    done
    if [[ -n $(docker ps -aq --filter "label=io.estuary.catalog-test=$tag") ]]; then
        echo "Failed to remove containers for $tag" >&2
        return 1
    fi
    if (( ${#images[@]} )); then docker image rm "${images[@]}" >/dev/null; fi
}
trap cleanup EXIT
for binary in "$@"; do
    name=$(basename "$binary")
    image="ghcr.io/estuary/$name:$tag"
    cp "$binary" "$work/context/amd64/$name"
    cp "docker/$name.Dockerfile" "$work/context/Dockerfile"
    docker build --quiet --platform linux/amd64 -t "$image" "$work/context"
    images+=("$image")
done
cp -rL examples "$work/"
if [[ -d ops-catalog ]]; then cp -rL ops-catalog "$work/"; fi
export FLOW_CATALOG_DOCKER="$(command -v docker)"
export FLOW_CATALOG_IMAGE_TAG="$tag"
export PATH="$PWD/tools/bazel/catalog-bin:$PATH"
cd "$work"
bash examples/test-catalog.sh "$suite"

#!/usr/bin/env bash
set -euo pipefail

package=$1
harness=$PWD/$2
runner=$PWD/tools/bazel/run-libtest.sh
export INSTA_WORKSPACE_ROOT=$PWD INSTA_UPDATE=no
case $3 in
    docker)
        docker version >/dev/null
        init=$(realpath -s "$4")
        export PATH="$(dirname "$init"):$PATH"
        # The Cargo tests return early when this binary cannot be found.
        [[ $(command -v flow-connector-init) == "$init" ]]
        ;;
    sops)
        export PATH="$(dirname "$(realpath -s "$4")"):$PATH"
        export SOPS_AGE_KEY
        SOPS_AGE_KEY=$(python3 -c 'import tomllib; print(tomllib.load(open(".cargo/config.toml", "rb"))["env"]["SOPS_AGE_KEY"])')
        ;;
    broker)
        export PATH="$(dirname "$(realpath -s "$4")"):$PATH"
        export GOBIN="$(dirname "$(realpath -s "$5")")"
        ;;
esac
# Broker Unix sockets have a short path limit. Keep database files on Bazel's filesystem.
short=$(mktemp -d /tmp/flow-it-XXXXXXXX)
trap 'rm -r -- "$short"' EXIT
ln -s "$TEST_TMPDIR" "$short/data"
export TMPDIR="$short/data"
cd "$package"
"$runner" "$harness"

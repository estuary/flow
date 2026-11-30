#!/usr/bin/env bash
set -euo pipefail
formatter=$1
shift
while (( $# )); do
    edition=$1 count=$2
    shift 2
    "$formatter" --check --edition "$edition" "${@:1:count}"
    shift "$count"
done

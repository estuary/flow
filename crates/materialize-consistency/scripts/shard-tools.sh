#!/bin/bash
# Shard surgery for the consistency suite, over `gazctl`.
#
# This is not part of `flowctl` on purpose. Unassigning a shard is a local test
# affordance, not something a connector author or an operator needs from the CLI, and
# the suite is its only caller. `gazctl` already does it; all that was missing was a way
# to point it at a Flow data plane, which `flowctl raw gazctl-env` provides.
#
# Usage:
#   shard-tools.sh unassign <task>
set -euo pipefail

usage() {
    echo "usage: $(basename "$0") unassign <task> [options]" >&2
    exit 2
}

[ $# -ge 2 ] || usage
COMMAND=$1
TASK=$2
shift 2

# Resolves the path of a CLI implemented in Go, rather than assuming it is on PATH: the
# suite spawns this script with a minimal environment. `mise run local:stack` builds both
# tools into this stack's own GOBIN, which is checked first; the GOPATH and ~/go/bin
# fallbacks are for a manual invocation outside a stack.
resolve_tool_path() {
    local var=$1 name=$2
    if [ -n "${!var:-}" ]; then echo "${!var}"; return; fi
    if command -v "${name}" >/dev/null 2>&1; then command -v "${name}"; return; fi
    local candidate
    for candidate in "${GOBIN:-}/${name}" "$(go env GOPATH 2>/dev/null)/bin/${name}" \
        "${HOME}/go/bin/${name}"; do
        [ -x "${candidate}" ] && { echo "${candidate}"; return; }
    done
    echo "error: ${name} not found; set ${var} to its path" >&2
    exit 1
}

FLOWCTL=$(resolve_tool_path FLOWCTL flowctl)
GAZCTL=$(resolve_tool_path GAZCTL gazctl)
SELECTOR="estuary.dev/task-name=${TASK}"

# Authorize gazctl against the task's data plane. `--name` resolves the data plane from
# the catalog name, so the task must exist.
authorize() {
    local env
    env=$("${FLOWCTL}" raw gazctl-env --name "${TASK}" --admin)
    eval "${env}"
    export BROKER_ADDRESS BROKER_AUTH_TOKEN CONSUMER_ADDRESS CONSUMER_AUTH_TOKEN
}

case "${COMMAND}" in
unassign)
    authorize
    "${GAZCTL}" shards unassign --selector "${SELECTOR}"
    ;;

*)
    usage
    ;;
esac

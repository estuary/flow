#!/usr/bin/env bash
set -euo pipefail

# Supabase writes project metadata and creates Docker resources by project ID.
# A private project lets different tests and live worktrees use separate databases.
project=$(mktemp -d "${TEST_TMPDIR}/flow-db-XXXXXXXX")
export FLOW_SUPABASE_PROJECT_ID=$(basename "$project" | tr '[:upper:]' '[:lower:]')
export PATH="$(dirname "$(realpath "$1")"):$PATH"
shift
export FLOW_PORT_SUPABASE_DB=$(python3 -c 'import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])')
# db start parses these settings but only launches Postgres.
export FLOW_PORT_SUPABASE_API=54321 FLOW_PORT_SUPABASE_STUDIO=54323
export FLOW_PORT_SUPABASE_MAILPIT=54324 FLOW_SITE_URL=http://localhost:3000
export FLOW_PG_URL="postgresql://postgres:postgres@127.0.0.1:${FLOW_PORT_SUPABASE_DB}/postgres"

export DATABASE_URL="$FLOW_PG_URL"

mkdir "$project/supabase"
cp -rL supabase/{config.toml,seed.sql,migrations} "$project/supabase/"
# Docker permits only one prune operation at a time, even across distinct projects.
stop_postgres() {
    local attempt output
    for attempt in 1 2 3 4 5; do
        if output=$(supabase stop --no-backup --workdir "$project" 2>&1); then
            return 0
        fi
        echo "$output" >&2
        [[ "$output" == *"a prune operation is already running"* ]] || return 1
        sleep "$attempt"
    done
    return 1
}
trap stop_postgres EXIT
bash local/supabase-with-registry-fallback.sh db start --workdir "$project"
"$@"

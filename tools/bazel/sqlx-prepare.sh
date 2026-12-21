#!/usr/bin/env bash
set -euo pipefail

# Regenerate SQLx's prepared queries, as `cargo sqlx prepare` does. Each crate
# whose query macros read .sqlx compiles against DATABASE_URL, and each macro
# writes the queries it checked. Production code (and the fibonacci test)
# prepares into the workspace .sqlx. Tests of the crates below prepare into
# their crate's .sqlx, keeping only queries the workspace lacks.
cd "$(dirname "$0")/../.."
: "${DATABASE_URL:?DATABASE_URL must name a migrated database}"
test_crates=(agent control-plane-api data-plane-controller)
query_crates='attr(rustc_env, "SQLX_OFFLINE_DIR", //...)'

root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT

# Each pass names a fresh directory in the env file, so its targets recompile
# and their macros write there. Compiles read the database, so Rustc runs
# outside the sandbox.
prepare() {
    local dir=$1
    shift
    mkdir -p "$dir"
    printf 'DATABASE_URL=%s\nSQLX_OFFLINE=false\nSQLX_OFFLINE_DIR=%s\n' "$DATABASE_URL" "$dir" \
        > tools/bazel/sqlx-prepare/prepare.env
    bazel build --define=sqlx_prepare=1 --strategy=Rustc=local "$@"
}

prepare "$root/.sqlx" //crates/automations:fibonacci_harness $(bazel query \
    "kind('rust_library|rust_binary', $query_crates) except attr(name, '_for_test\$', $query_crates)")
for crate in "${test_crates[@]}"; do
    prepare "$root/crates/$crate/.sqlx" $(bazel query \
        "kind(rust_test, rdeps(//crates/$crate/..., $query_crates, 1)) intersect //crates/$crate/...")
done
rm -f tools/bazel/sqlx-prepare/prepare.env

rm -f .sqlx/query-*.json
cp "$root"/.sqlx/query-*.json .sqlx/
python3 tools/bazel/sqlx_inputs.py
for crate in "${test_crates[@]}"; do
    rm -f "crates/$crate/.sqlx/"query-*.json
    cp "$root/crates/$crate/.sqlx/"query-*.json "crates/$crate/.sqlx/" 2>/dev/null || true
    python3 tools/bazel/sqlx_inputs.py --test-crate "$crate"
done

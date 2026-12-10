#!/usr/bin/env bash
# Shared helpers for build tasks. Sourced, not run.

# Format the generated Rust sources which a crate root pulls in with
# `include!()` instead of a `mod` declaration: the `*.serde.rs` bindings, and
# the `connector.rs` of proto-flow and proto-grpc. `cargo fmt` reaches a file
# only by walking `mod` declarations, so it never sees these. Everything
# checked in is formatted, so pass `--check` to verify instead of rewrite.
rustfmt_included_sources() {
    # rustfmt, unlike `cargo fmt`, has no manifest to take the edition from.
    local edition
    edition="$(sed -n 's/^edition = "\(.*\)"$/\1/p' Cargo.toml)"

    local src files
    for src in crates/proto-flow/src crates/proto-gazette/src crates/proto-grpc/src; do
        # Every `include!()` is in lib.rs, so its path is relative to $src.
        mapfile -t files < <(sed -n "s|.*include!(\"\([^\"]*\)\").*|$src/\1|p" "$src/lib.rs")

        # rustfmt reads stdin when given no files.
        if [ "${#files[@]}" -gt 0 ]; then
            rustfmt --edition "$edition" "$@" "${files[@]}"
        fi
    done
}

# Package flowctl's release assets for one platform, from the binaries of
# directory $1 into directory $2, under asset name $3. flowctl runs `sops` and
# `flow-connector-init` from beside itself, so the tarball holds every binary
# of $1, to unpack flat into one directory. The loose flowctl asset serves
# existing download links. Each asset is written under a dot-name and then
# renamed, so a download never sees a partial file.
package_flowctl_release() {
    local bins="$1" out="$2" asset="$3"

    mkdir -p "${out}"
    cp "${bins}/flowctl" "${out}/.${asset}"
    # shellcheck disable=SC2046 # Binary names have no spaces.
    tar -C "${bins}" -czf "${out}/.${asset}.tar.gz" $(ls "${bins}")
    mv -f "${out}/.${asset}" "${out}/${asset}"
    mv -f "${out}/.${asset}.tar.gz" "${out}/${asset}.tar.gz"
}

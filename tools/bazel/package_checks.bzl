"""Declare per-package inputs for the Cargo workspace checks."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")
load(":format_targets.bzl", "FORMAT_TARGETS")

def cargo_package_checks():
    native.filegroup(
        name = "cargo_graph_inputs",
        srcs = ["Cargo.toml"] + native.glob([
            "build.rs", "src/lib.rs", "src/main.rs", "src/bin/**/*.rs",
            "examples/**/*.rs", "benches/**/*.rs", "tests/**/*.rs",
        ], allow_empty = True),
        visibility = ["//:__pkg__"],
    )
    native.filegroup(
        name = "sqlx_generator_inputs",
        srcs = ["Cargo.toml"] + native.glob([
            "src/**/*.rs", "src/**/*.sql", "tests/**/*.rs", "tests/**/*.sql", ".sqlx/query-*.json",
        ], allow_empty = True),
        visibility = ["//:__pkg__"],
    )
    package = native.package_name()
    groups = FORMAT_TARGETS[package]
    formatter = "@rules_rust//rust/toolchain:current_rustfmt_toolchain"
    args = ["$(rootpath " + formatter + ")"]
    for edition, roots in groups.items():
        args.extend([edition, str(len(roots))] + [package + "/" + root for root in roots])
    sh_test(
        name = "fmt_test",
        srcs = ["//tools/bazel:format-test.sh"],
        args = args,
        data = native.glob(["**/*.rs"]) + [formatter],
        size = "small",
    )

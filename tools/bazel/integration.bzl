"""Run a Cargo integration harness with its package's fixtures and working directory."""

load("@rules_rust//rust:defs.bzl", "rust_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load(":cargo.bzl", "cargo_target")

def cargo_integration_test(name, **kwargs):
    """Link the runtime and connector harnesses with RocksDB's native Snappy dependency."""
    cargo_test(
        name = name,
        compile_data = ["//native:libsnappy.a"],
        rustc_flags = ["-Clink-arg=$(execpath //native:libsnappy.a)"],
        **kwargs
    )

def cargo_test(
        name,
        data = [],
        library = None,
        fixture = "local",
        extra_srcs = [],
        compile_data = [],
        rustc_env = {},
        rustc_flags = []):
    harness = name + "_harness"
    source = {"crate": library} if library else {
        "srcs": ["tests/" + name + ".rs"] + extra_srcs,
        "crate_name": name,
        "crate_root": "tests/" + name + ".rs",
        "edition": "2024",
    }
    cargo_target(
        rust_test,
        name = harness,
        compile_data = compile_data,
        rustc_env = rustc_env,
        rustc_flags = rustc_flags,
        tags = ["manual"],
        **source
    )
    # Insta reads an integration harness's snapshots from its package.
    snapshots = [
        snapshot
        for snapshot in native.glob(["tests/snapshots/" + name + "__*.snap"], allow_empty = True)
        if snapshot not in data
    ]
    tools = {
        "local": [],
        "broker": ["//go/gazette/etcdtest:server", "//go/gazette/cmd/gazette"],
        "docker": ["//musl:connector-init"],
    }[fixture]
    sh_test(
        name = name + "_test",
        srcs = ["//tools/bazel:run-integration.sh"],
        args = [native.package_name(), "$(rootpath :" + harness + ")", fixture] +
               ["$(rootpath " + tool + ")" for tool in tools],
        data = [":" + harness, "//tools/bazel:run-libtest.sh"] + data + tools + snapshots,
        size = "large",
        tags = ["external", "no-remote", "no-sandbox"] if fixture == "docker" else [],
    )

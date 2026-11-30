"""Compile Flow libraries and the browser test for wasm32-unknown-unknown."""

load("@rules_rust//rust:defs.bzl", "rust_library")
load(":cargo_targets.bzl", "CARGO_TARGETS")

def wasm_library():
    package = native.package_name()
    crate = package.split("/")[-1]
    name = crate + "_wasm"
    rust_library(
        name = name,
        srcs = native.glob(["src/**/*.rs"]),
        compile_data = native.glob(["src/**"], exclude = ["src/**/*.rs"], allow_empty = True),
        crate_name = crate.replace("-", "_"),
        crate_root = "src/lib.rs",
        rustc_flags = ["-Dwarnings", "-Copt-level=1"],
        target_compatible_with = ["@platforms//cpu:wasm32"],
        visibility = ["//visibility:public"],
        **CARGO_TARGETS[package + ":" + name]
    )

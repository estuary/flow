"""Compile Flow libraries, the browser test and the npm package for wasm32-unknown-unknown."""

load("@rules_rust//rust:defs.bzl", "rust_library", "rust_shared_library")
load(":cargo_targets.bzl", "CARGO_TARGETS")
load(":platform_binary.bzl", "platform_binary")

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
        rustc_flags = ["-Dwarnings"],
        target_compatible_with = ["@platforms//cpu:wasm32"],
        visibility = ["//visibility:public"],
        **CARGO_TARGETS[package + ":" + name]
    )

def wasm_npm_package(name, scope, out_name):
    """Package this crate for npm, as `wasm-pack build` and `npm pack` do.

    The cdylib builds for wasm32 at the build's optimization level, so
    --config=release optimizes it as Cargo's release profile does. Cargo
    applies no LTO to a crate that is also an rlib, as flow-web is, so
    neither does this.
    """
    package = native.package_name()
    crate = package.split("/")[-1]
    attrs = dict(CARGO_TARGETS[package + ":" + crate + "_wasm"])
    rust_shared_library(
        name = name + "_cdylib",
        srcs = native.glob(["src/**/*.rs"]),
        compile_data = native.glob(["src/**"], exclude = ["src/**/*.rs"], allow_empty = True),
        crate_name = crate.replace("-", "_"),
        crate_root = "src/lib.rs",
        rustc_flags = ["-Dwarnings"],
        tags = ["manual"],
        target_compatible_with = ["@platforms//cpu:wasm32"],
        **attrs
    )
    platform_binary(
        name = name + "_wasm",
        binary = ":" + name + "_cdylib",
        lto = "off",
        platform = "//wasm:platform",
    )
    native.genrule(
        name = name,
        srcs = [":" + name + "_wasm", "Cargo.toml", "README.md"],
        outs = [name + ".tgz"],
        tools = [
            "//tools/bazel:npm_package.py",
            "//wasm:bindgen",
            "//wasm:wasm_opt",
        ],
        cmd = " ".join([
            "python3 $(location //tools/bazel:npm_package.py)",
            "--wasm $(location :%s_wasm)" % name,
            "--manifest $(location Cargo.toml)",
            "--readme $(location README.md)",
            "--wasm-bindgen $(execpath //wasm:bindgen)",
            "--wasm-opt $(execpath //wasm:wasm_opt)",
            "--scope " + scope,
            "--out-name " + out_name,
            "--output $@",
        ]),
        visibility = ["//visibility:public"],
    )

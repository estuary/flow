"""Apply Cargo's resolved features and dependency edges to a Rust rule."""

load("@rules_rust//rust:defs.bzl", "rust_doc_test", "rust_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load(":cargo_targets.bzl", "CARGO_TARGETS", "MACOS_OVERRIDES")
load(":sqlx_inputs.bzl", "SQLX_INPUTS")

# Postgres and Bigtable fixtures start containers on the host Docker daemon.
# The pinned Supabase CLI selects its images by version, and with-bigtable.sh
# pins the emulator by digest, so declared inputs determine a result and Bazel
# may cache and share it. Docker access requires running outside the sandbox
# and on a host with a daemon.
FIXTURE_TAGS = ["no-remote-exec", "no-sandbox"]

# A rustc_env value that is the release version under --stamp and "dev" otherwise.
# Only crates that declare it are stamped, so a new tag recompiles just those.
FLOW_VERSION = "{STABLE_FLOW_VERSION}"

def cargo_target(rule, name, build_scripts = [], sqlx_sources = "src", cargo_name = None, **kwargs):
    kwargs["rustc_flags"] = kwargs.get("rustc_flags", []) + ["-Dwarnings"]
    # The development default that .cargo/config.toml gives Cargo.
    env = dict({"FLOW_VERSION": "dev"}, **kwargs.get("rustc_env", {}))
    variants = {"//conditions:default": {k: "dev" if v == FLOW_VERSION else v for k, v in env.items()}}
    if FLOW_VERSION in env.values():
        variants["//tools/bazel:stamped"] = env
        kwargs["stamp"] = -1
    if "SQLX_OFFLINE_DIR" in env:
        # tools/bazel/sqlx-prepare.sh compiles query crates against a live
        # database. The env file it writes names the database and the directory
        # where their macros write prepared queries. Migrations become inputs,
        # so a schema change recompiles them.
        variants["//tools/bazel:sqlx_prepare"] = {
            k: v
            for k, v in variants["//conditions:default"].items()
            if k not in ("SQLX_OFFLINE", "SQLX_OFFLINE_DIR")
        }
        kwargs["rustc_env_files"] = kwargs.get("rustc_env_files", []) + select({
            "//tools/bazel:sqlx_prepare": ["//tools/bazel/sqlx-prepare:prepare.env"],
            "//conditions:default": [],
        })
        compile_data = kwargs.get("compile_data", [])
        if "//:migrations" not in compile_data:
            kwargs["compile_data"] = compile_data + select({
                "//tools/bazel:sqlx_prepare": ["//:migrations"],
                "//conditions:default": [],
            })
    kwargs["rustc_env"] = select(variants) if len(variants) > 1 else variants["//conditions:default"]
    key = native.package_name() + ":" + (cargo_name or name)
    sqlx = SQLX_INPUTS.get(native.package_name().removeprefix("crates/") + "/" + sqlx_sources, [])
    if sqlx and not name.endswith("_musl"):
        kwargs["compile_data"] = kwargs.get("compile_data", []) + sqlx
    if key not in CARGO_TARGETS:
        fail("Missing Cargo unit: " + key)
    crate = kwargs.get("crate", "")
    if crate.startswith(":") and native.package_name() + crate + "_for_test" in CARGO_TARGETS:
        kwargs["crate"] = crate + "_for_test"
    for suffix in ["", "_for_test"]:
        if key + suffix in CARGO_TARGETS:
            attrs = dict(CARGO_TARGETS[key + suffix])
            for field, value in MACOS_OVERRIDES.get(key + suffix, {}).items():
                attrs[field] = select({
                    "@platforms//os:macos": value,
                    "//conditions:default": attrs[field],
                })
            attrs["deps"] = attrs["deps"] + build_scripts
            if suffix:
                attrs["testonly"] = True
            rule(name = name + suffix, **dict(attrs, **kwargs))

def cargo_unit_test(crate = None, **kwargs):
    cargo_target(
        rust_test,
        name = "unit_test",
        crate = crate or ":" + native.package_name().split("/")[-1],
        data = native.glob(["src/**/snapshots/**"], allow_empty = True),
        env = {"INSTA_WORKSPACE_ROOT": ".", "INSTA_UPDATE": "no"},
        **kwargs
    )

def cargo_database_unit_test(crate, data = [], name = "unit_test", filters = [], workers = 1, serial_filters = []):
    """Run each libtest case against private Postgres and Bigtable fixtures."""
    if serial_filters and (workers < 2 or not filters):
        fail("Separate serial and parallel fixture cases need two workers and both selections")
    cargo_target(
        rust_test,
        name = "unit_harness",
        crate = crate,
        compile_data = [":test_queries", "//:migrations", "//native:libsnappy.a"],
        rustc_flags = ["-Clink-arg=$(execpath //native:libsnappy.a)"],
        tags = ["manual"],
    )

    sh_test(
        name = name,
        size = "enormous",
        srcs = ["//tools/bazel:with-postgres.sh"],
        args = [
            "$(rootpath //:supabase_cli)",
            "$(rootpath //tools/bazel:with-bigtable.sh)",
            "$(rootpath //tools/bazel:run-db-tests.sh)",
            "$(rootpath //:sops)",
            "$(rootpath :unit_harness)",
        ] + filters,
        data = [
            ":unit_harness",
            "//:.cargo/config.toml",
            "//:sops",
            "//:postgres_fixture",
            "//:supabase_cli",
            "//tools/bazel:run-db-tests.sh",
            "//tools/bazel:run-libtest.sh",
            "//tools/bazel:with-bigtable.sh",
        ] + data + native.glob(["src/**/snapshots/**", "src/**/*.sql", "src/**/*.graphql"], allow_empty = True),
        env = {
            "CARGO_MANIFEST_DIR": native.package_name(),
            "FLOW_LIBTEST_JOBS": str(workers),
            "FLOW_SERIAL_CASE_FILTERS": "\n".join(serial_filters),
            "INSTA_WORKSPACE_ROOT": ".",
            "INSTA_UPDATE": "no",
        },
        tags = FIXTURE_TAGS + ["cpu:" + str(workers)],
    )

def workspace_doc_test():
    package = native.package_name()
    attrs = CARGO_TARGETS[package + ":doc_test"]
    # Rustdoc inherits the crate's normal dependencies. Cargo also makes the
    # package's dev-dependencies available to fenced examples.
    rust_doc_test(
        name = "doc_test",
        crate = attrs["crate"],
        rustdoc_flags = ["-Dwarnings"],
        deps = attrs["deps"],
        proc_macro_deps = attrs["proc_macro_deps"],
        crate_features = attrs["crate_features"],
    )

def workspace_harness(
        name,
        crate = None,
        crate_name = None,
        crate_root = None,
        edition = "2024",
        extra_srcs = [],
        compile_data = [],
        data = [],
        rocksdb = False,
        sops = False,
        postgres = False,
        bigtable = False,
        real_tmpdir = False,
        shard_count = None):
    """Run a native Cargo lib, bin, or integration harness one case per process."""
    harness = name + "_harness"
    inputs = {"crate": crate} if crate else {
        "crate_name": crate_name,
        "crate_root": crate_root,
        "edition": edition,
        "srcs": [crate_root] + extra_srcs,
    }
    flags = []
    if rocksdb:
        compile_data = compile_data + ["//native:libsnappy.a"]
        # The transitive CXX objects use GCC's out-of-line atomics on ARM64.
        flags = ["-Clink-arg=$(execpath //native:libsnappy.a)"] + select({
            "@platforms//cpu:aarch64": ["-Clink-arg=-lgcc"],
            "//conditions:default": [],
        })

    runner = "//tools/bazel:run-integration.sh"
    if sops and real_tmpdir:
        fail("A harness takes either sops or real_tmpdir")
    fixture = "sops" if sops else "tmpdir" if real_tmpdir else "local"
    args = [native.package_name(), "$(rootpath :" + harness + ")", fixture]
    files = [":" + harness, "//tools/bazel:run-libtest.sh", "Cargo.toml"] + data
    files += native.glob(["src/**/snapshots/*.snap", "tests/**/snapshots/*.snap"], allow_empty = True)
    if sops:
        args += ["$(rootpath //:sops)"]
        files += ["//:sops", "//:.cargo/config.toml"]
    if bigtable:
        args = ["$(rootpath %s)" % runner] + args
        files += [runner]
        runner = "//tools/bazel:with-bigtable.sh"
    if postgres:
        args = ["$(rootpath //:supabase_cli)", "$(rootpath %s)" % runner] + args
        files += ["//:postgres_fixture", "//:supabase_cli", runner]
        runner = "//tools/bazel:with-postgres.sh"
        compile_data = compile_data + ["//:migrations"]

    cargo_target(
        rust_test,
        name = harness,
        cargo_name = name,
        compile_data = compile_data,
        rustc_flags = flags,
        rustc_env = {"SQLX_OFFLINE": "true", "SQLX_OFFLINE_DIR": ".sqlx"} if postgres else {},
        tags = ["manual"],
        **inputs
    )
    sh_test(
        name = name,
        shard_count = shard_count,
        srcs = [runner],
        args = args,
        data = files,
        tags = FIXTURE_TAGS if postgres or bigtable else [],
    )

"""Expose the native archives provisioned by the Ubuntu dev VM as Bazel inputs."""

def _impl(ctx):
    arch = {"amd64": "x86_64", "aarch64": "aarch64", "x86_64": "x86_64"}.get(ctx.os.arch)
    if not arch or ctx.os.name != "linux":
        fail("//:stack requires an Ubuntu x86-64 or ARM64 build host")
    system_lib = "/usr/lib/{}-linux-gnu".format(arch)
    home = ctx.getenv("HOME")
    rocks = ctx.getenv("ROCKSDB_LIB_DIR", home + "/rocksdb-9.10.0/lib")
    headers = ctx.getenv("ROCKSDB_INCLUDE_DIR", home + "/rocksdb-9.10.0/include")
    for name, source in {
        "librocksdb.a": rocks + "/librocksdb.a",
        "include": headers,
        "libsnappy.a": ctx.getenv("SNAPPY_LIB_DIR", system_lib) + "/libsnappy.a",
        "libjemalloc.a": ctx.getenv("JEMALLOC_OVERRIDE", system_lib + "/libjemalloc.a"),
    }.items():
        if not ctx.path(source).exists:
            fail("Missing {}. Run mise run build:rocksdb and install the Ubuntu development packages.".format(source))
        ctx.symlink(source, name)
    ctx.file("BUILD.bazel", """
load("@rules_cc//cc:cc_library.bzl", "cc_library")
package(default_visibility = ["//visibility:public"])
exports_files(["librocksdb.a", "libsnappy.a", "libjemalloc.a"])
filegroup(name = "headers", srcs = glob(["include/**"]))
cc_library(name = "rocks_headers", hdrs = [":headers"], includes = ["include"])
""")

flow_native = repository_rule(implementation = _impl, local = True)

"""Embed a binary's packages as cargo-auditable's .dep-v0 section."""

load(":auditable_packages.bzl", "AUDITABLE_PACKAGES")

def _auditable_binary_impl(ctx):
    key = ctx.attr.triple + ":" + ctx.attr.package_binary
    if key not in AUDITABLE_PACKAGES:
        fail("No packages generated for " + key + "; run tools/bazel/resolve.py")
    packages = ctx.actions.declare_file(ctx.label.name + ".dep-v0.json")
    ctx.actions.write(packages, AUDITABLE_PACKAGES[key])
    out = ctx.actions.declare_file(ctx.label.name)
    # Image scanners such as Syft and Trivy read the zlib-compressed JSON from
    # this non-loaded section, as they do for `cargo auditable` builds.
    ctx.actions.run_shell(
        inputs = [ctx.file.binary, packages],
        outputs = [out],
        command = """
python3 -c 'import sys, zlib; sys.stdout.buffer.write(zlib.compress(open(sys.argv[1], "rb").read()))' "$1" > "$3.dep-v0"
objcopy --add-section .dep-v0="$3.dep-v0" --set-section-flags .dep-v0=noload,readonly "$2" "$3"
rm "$3.dep-v0"
""",
        arguments = [packages.path, ctx.file.binary.path, out.path],
        mnemonic = "AuditableBinary",
        progress_message = "Embedding the package list of %{label}",
    )
    return [DefaultInfo(files = depset([out]), executable = out)]

auditable_binary = rule(
    implementation = _auditable_binary_impl,
    attrs = {
        "binary": attr.label(allow_single_file = True, mandatory = True),
        "package_binary": attr.string(mandatory = True, doc = "Cargo's name for the binary."),
        "triple": attr.string(mandatory = True, doc = "<arch>-<libc>, as resolve.py keys them."),
    },
    executable = True,
)

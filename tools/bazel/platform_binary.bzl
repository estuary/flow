"""Expose one cross-compiled output to a target running on the host."""

_LTO = "@rules_rust//rust/settings:lto"

def _platform_impl(settings, attr):
    return {
        "//command_line_option:platforms": str(attr.platform),
        _LTO: attr.lto or settings[_LTO],
    }

_platform = transition(
    implementation = _platform_impl,
    inputs = [_LTO],
    outputs = ["//command_line_option:platforms", _LTO],
)

def _binary_impl(ctx):
    return [DefaultInfo(files = ctx.attr.binary[0][DefaultInfo].files)]

platform_binary = rule(
    implementation = _binary_impl,
    attrs = {
        "platform": attr.label(mandatory = True),
        "binary": attr.label(cfg = _platform, mandatory = True),
        # Overrides the build's LTO mode for the binary and its dependencies.
        "lto": attr.string(values = ["", "off", "thin", "fat"]),
        "_allowlist_function_transition": attr.label(default = "@bazel_tools//tools/allowlists/function_transition_allowlist"),
    },
)

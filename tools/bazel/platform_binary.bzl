"""Expose one cross-compiled output to a target running on the host."""

def _platform_impl(settings, attr):
    return {"//command_line_option:platforms": str(attr.platform)}

_platform = transition(
    implementation = _platform_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms"],
)

def _binary_impl(ctx):
    return [DefaultInfo(files = ctx.attr.binary[0][DefaultInfo].files)]

platform_binary = rule(
    implementation = _binary_impl,
    attrs = {
        "platform": attr.label(mandatory = True),
        "binary": attr.label(cfg = _platform, mandatory = True),
        "_allowlist_function_transition": attr.label(default = "@bazel_tools//tools/allowlists/function_transition_allowlist"),
    },
)

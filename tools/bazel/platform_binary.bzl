"""Expose one cross-compiled output to a target running on the host."""

_LTO = "@rules_rust//rust/settings:lto"
_MACOS_MINIMUM_OS = "//command_line_option:macos_minimum_os"

def _platform_impl(settings, attr):
    return {
        "//command_line_option:platforms": str(attr.platform),
        _LTO: attr.lto or settings[_LTO],
        _MACOS_MINIMUM_OS: attr.macos_minimum_os or settings[_MACOS_MINIMUM_OS],
    }

_platform = transition(
    implementation = _platform_impl,
    inputs = [_LTO, _MACOS_MINIMUM_OS],
    outputs = ["//command_line_option:platforms", _LTO, _MACOS_MINIMUM_OS],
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
        # Overrides the oldest macOS the binary supports. The default is the
        # build host's version.
        "macos_minimum_os": attr.string(),
        "_allowlist_function_transition": attr.label(default = "@bazel_tools//tools/allowlists/function_transition_allowlist"),
    },
)

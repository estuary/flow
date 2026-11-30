"""Apply the platform CI policy to Go test processes."""

load("@rules_go//go:def.bzl", _go_test = "go_test")

def go_test(name, **kwargs):
    _go_test(
        name = name,
        timeout = "long",
        args = select({
            "//tools/bazel:go_ci_vet": ["-test.count=5", "-test.failfast", "-test.timeout=10m"],
            "//conditions:default": [],
        }),
        env = select({
            "//tools/bazel:go_ci_vet": {"GORACE": "halt_on_error=1"},
            "//conditions:default": {},
        }),
        **kwargs
    )

load("@rules_go//go:def.bzl", _go_library = "go_library")

def go_library(**kwargs):
    kwargs["cdeps"] = ["@@//native:rocks"]
    kwargs.pop("clinkopts", None)
    _go_library(**kwargs)

"""Pinned Linux tools for flow-web: its browser tests and its npm package."""

load("@bazel_tools//tools/build_defs/repo:http.bzl", "http_archive")

_ARCHIVES = {
    # wasm-pack 0.13.1 optimizes with binaryen version_117.
    "binaryen_amd64": (
        "https://github.com/WebAssembly/binaryen/releases/download/version_117/binaryen-version_117-x86_64-linux.tar.gz",
        "3dc677006555b355ea2da5e82602065a161d5e83eaefd3f759afa00b96e83212",
        "binaryen-version_117",
    ),
    "binaryen_arm64": (
        "https://github.com/WebAssembly/binaryen/releases/download/version_117/binaryen-version_117-aarch64-linux.tar.gz",
        "ad560204426015a815faa45693c83bef7d58677d38a39422c272a30ba4b6da2a",
        "binaryen-version_117",
    ),
    "bindgen_amd64": (
        "https://github.com/wasm-bindgen/wasm-bindgen/releases/download/0.2.130/wasm-bindgen-0.2.130-x86_64-unknown-linux-musl.tar.gz",
        "9687f3bb551b9f66f37ed32a40d7913a00f7962db653054e56857bc306c3227f",
        "wasm-bindgen-0.2.130-x86_64-unknown-linux-musl",
    ),
    "bindgen_arm64": (
        "https://github.com/wasm-bindgen/wasm-bindgen/releases/download/0.2.130/wasm-bindgen-0.2.130-aarch64-unknown-linux-musl.tar.gz",
        "99ffc93ce80081b91632e2b539b782821a8f3439ab0fddc645287462b2f55d3d",
        "wasm-bindgen-0.2.130-aarch64-unknown-linux-musl",
    ),
    "chrome_amd64": (
        "https://storage.googleapis.com/chrome-for-testing-public/158.0.8127.88/linux64/chrome-linux64.zip",
        "59e3b43f8b3aaa292238fbdcfb36a93127debd53e212510dcdc2cc8812b4b57e",
        "chrome-linux64",
    ),
    "chrome_arm64": (
        "https://storage.googleapis.com/chrome-for-testing-public/158.0.8127.88/linux-arm64/chrome-linux-arm64.zip",
        "91669b5de79af808d498037dd974e4b09461776a1b5240b3bb656abd17e5d3ab",
        "chrome-linux-arm64",
    ),
    "chromedriver_amd64": (
        "https://storage.googleapis.com/chrome-for-testing-public/158.0.8127.88/linux64/chromedriver-linux64.zip",
        "afabc2d0f866af4d9e209389f930ce34b5f2d365fb1b6c83874845cc123b0e2e",
        "chromedriver-linux64",
    ),
    "chromedriver_arm64": (
        "https://storage.googleapis.com/chrome-for-testing-public/158.0.8127.88/linux-arm64/chromedriver-linux-arm64.zip",
        "bfcf7b1276b47526ad01dde04c2768d818e7c2bdee383251df12b92d7dd03d24",
        "chromedriver-linux-arm64",
    ),
    "firefox_amd64": (
        "https://archive.mozilla.org/pub/firefox/releases/161.0/linux-x86_64/en-US/firefox-161.0.tar.xz",
        "3e9b1e5132d7b53b1ad968c7300281e90e6a0ef57d0656b1516202d686d25733",
        "firefox",
    ),
    "firefox_arm64": (
        "https://archive.mozilla.org/pub/firefox/releases/161.0/linux-aarch64/en-US/firefox-161.0.tar.xz",
        "b3c2992292efc4a2f7ab6abe2de0ba6e15a482d41813e469c255a2528cacf10a",
        "firefox",
    ),
    "geckodriver_amd64": (
        "https://github.com/mozilla/geckodriver/releases/download/v0.36.0/geckodriver-v0.36.0-linux64.tar.gz",
        "0bde38707eb0a686a20c6bd50f4adcc7d60d4f73c60eb83ee9e0db8f65823e04",
        "",
    ),
    "geckodriver_arm64": (
        "https://github.com/mozilla/geckodriver/releases/download/v0.36.0/geckodriver-v0.36.0-linux-aarch64.tar.gz",
        "b5fd13fc8f05ca99292700896d43fa986747a01b5fdc77f7bfc88a3707dc4241",
        "",
    ),
}

_EXECUTABLES = {
    "binaryen": ["bin/wasm-opt"],
    "bindgen": ["wasm-bindgen", "wasm-bindgen-test-runner"],
}

def _browser_tools(ctx):
    for name, (url, digest, prefix) in _ARCHIVES.items():
        tool = name.split("_")[0]
        executables = _EXECUTABLES.get(tool, [tool])
        http_archive(
            name = "flow_" + name,
            urls = [url],
            sha256 = digest,
            strip_prefix = prefix,
            build_file_content = """
package(default_visibility = ["//visibility:public"])
exports_files(%s)
filegroup(name = "runtime", srcs = glob(["**"], exclude = ["BUILD.bazel"]))
""" % repr(executables),
        )

browser_tools = module_extension(implementation = _browser_tools)

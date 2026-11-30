#!/usr/bin/env bash
set -euo pipefail

browser=$1
module=$(realpath "$2")
runner=$(realpath "$3")
binary=$(realpath "$4")
driver=$(realpath "$5")
export HOME="$TEST_TMPDIR/home" TMPDIR="$TEST_TMPDIR" WASM_BINDGEN_TEST_WEBDRIVER_JSON="$TEST_TMPDIR/webdriver.json"
mkdir -p "$HOME"
case "$browser" in
    chrome)
        # Chromium creates its singleton socket under TMPDIR, whose full Bazel path
        # can exceed the Unix socket address limit.
        short=$(mktemp -d /tmp/flow-chrome-XXXXXXXX)
        trap 'rm -r -- "$short"' EXIT
        ln -s "$TEST_TMPDIR" "$short/data"
        export TMPDIR="$short/data" CHROMEDRIVER="$driver"
        options="goog:chromeOptions"
        ;;
    firefox) export GECKODRIVER="$driver"; options="moz:firefoxOptions" ;;
esac
python3 -c 'import json,sys; json.dump({sys.argv[1]: {"binary": sys.argv[2]}}, sys.stdout)' "$options" "$binary" > "$WASM_BINDGEN_TEST_WEBDRIVER_JSON"
"$runner" "$module" | tee "$TEST_TMPDIR/results"
# The runner also exits successfully for a module with no browser tests.
grep -Eq '^test result: ok\. [1-9][0-9]* passed' "$TEST_TMPDIR/results"

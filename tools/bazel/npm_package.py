"""Package a wasm32 cdylib as an npm tarball, as `wasm-pack build` and `npm pack` do.

wasm-pack 0.13.1 generates bindings for the bundler target, optimizes the
module with `wasm-opt -O`, and writes package.json from the crate's manifest.
npm pack then archives the package.json's `files`, package.json and the
README under `package/`.
"""

import argparse
import gzip
import io
import json
import pathlib
import subprocess
import tarfile
import tempfile
import tomllib

# npm pack stamps every entry with this time, so tarballs are reproducible.
NPM_MTIME = 499162500


def package_json(manifest, scope, out_name):
    package = manifest["package"]
    # wasm-pack's field order, for the bundler target.
    return {
        "name": f"@{scope}/{package['name']}",
        "type": "module",
        "collaborators": package["authors"],
        "version": package["version"],
        "license": package["license"],
        "files": [
            f"{out_name}_bg.wasm",
            f"{out_name}.js",
            f"{out_name}_bg.js",
            f"{out_name}.d.ts",
        ],
        "main": f"{out_name}.js",
        "types": f"{out_name}.d.ts",
        "sideEffects": [f"./{out_name}.js", "./snippets/*"],
    }


def tarball(entries, output):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for name, content in entries:
            info = tarfile.TarInfo("package/" + name)
            info.size = len(content)
            info.mode = 0o644
            info.mtime = NPM_MTIME
            tar.addfile(info, io.BytesIO(content))
    with gzip.GzipFile(output, mode="wb", mtime=0) as out:
        out.write(data.getvalue())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wasm", required=True, type=pathlib.Path)
    parser.add_argument("--manifest", required=True, type=pathlib.Path)
    parser.add_argument("--readme", required=True, type=pathlib.Path)
    parser.add_argument("--wasm-bindgen", required=True)
    parser.add_argument("--wasm-opt", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--out-name", required=True)
    parser.add_argument("--output", required=True, type=pathlib.Path)
    args = parser.parse_args()

    manifest = tomllib.loads(args.manifest.read_text())
    package = package_json(manifest, args.scope, args.out_name)

    with tempfile.TemporaryDirectory() as tmp:
        out = pathlib.Path(tmp)
        subprocess.run(
            [args.wasm_bindgen, "--target", "bundler", "--typescript",
             "--out-dir", out, "--out-name", args.out_name, args.wasm],
            check=True,
        )
        module = out / f"{args.out_name}_bg.wasm"
        subprocess.run([args.wasm_opt, module, "-o", module, "-O"], check=True)

        # wasm-pack writes package.json with two-space indent and no trailing newline.
        entries = [("package.json", json.dumps(package, indent=2).encode())]
        entries += [(name, (out / name).read_bytes()) for name in package["files"]]
        entries.append(("README.md", args.readme.read_bytes()))
        tarball(entries, args.output)


if __name__ == "__main__":
    main()

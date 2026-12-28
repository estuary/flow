#!/usr/bin/env python3
"""Refresh Bazel's resolver manifests from Cargo's selected build and test units."""
import argparse
from collections import defaultdict
from functools import cache
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import tomllib

ROOT = Path(__file__).absolute().parents[2]
GNU_PACKAGES = (
    "agent", "bindings", "config-encryption", "connector", "connector-vmm", "data-plane-controller",
    "dekaf", "disk-daemon", "flowctl", "oidc-discovery-server", "runtime-sidecar",
)


UNIT_CRATES = (
    "allocator", "assemble", "async-process", "avro", "billing-types", "catalog-stats", "cgo",
    "derive-sqlite", "discover", "extractors", "flow-client-next", "gazette", "iam-auth", "json",
    "labels", "locate-bin", "models", "oauth-server", "ops", "proto-flow", "proto-gazette",
    "proto-grpc", "service-kit", "tables", "tuple", "validation",
)
# Cargo target names map to the Bazel rule compiling the harness.
TEST_HARNESSES = {
    **{(name, name.replace("-", "_"), "lib"): "unit_test" for name in UNIT_CRATES},
    ("catalog-tests", "catalog_tests", "test"): "catalog_tests_harness",
    ("catalog-tests", "derive_sqlite", "test"): "derive_sqlite_harness",
    ("catalog-tests", "timeouts", "test"): "timeouts_harness",
    ("connector", "e2e", "test"): "e2e_harness",
    ("connector", "prune", "test"): "prune_harness",
    ("flowctl", "vmm", "test"): "vmm_harness",
    ("runtime-local", "execution", "test"): "execution_harness",
    ("dekaf", "field_extraction_tests", "test"): "field_extraction_tests_harness",
    ("e2e-support", "hello_world", "test"): "hello_world_harness",
    ("flowctl", "sync_now", "test"): "sync_now_harness",
    ("runtime-local", "connector_state", "test"): "connector_state_harness",
    ("runtime-next", "split_e2e", "test"): "split_e2e_harness",
    ("runtime-next", "status_message_bounds", "test"): "status_message_bounds_harness",
    ("runtime-next", "sync_now_e2e", "test"): "sync_now_e2e_harness",
    ("shuffle", "scenario_fixtures", "test"): "scenario_fixtures_harness",
    ("shuffle", "scenario_fuzz", "test"): "scenario_fuzz_harness",
    ("catalog-tests", "catalog_tests", "lib"): "unit_harness",
    ("connector", "connector", "lib"): "unit_harness",
    ("runtime", "runtime", "lib"): "unit_harness",
    ("runtime-local", "runtime_local", "lib"): "unit_harness",
    ("runtime-next", "runtime_next", "lib"): "unit_harness",
    **{("doc", name, "test"): name + "_harness" for name in (
        "combiner_perf", "extractor_perf", "extractor_plan_fuzz", "merge_patch_fuzz",
        "redact_fuzz", "reduce_annotations_test", "shape_fuzz", "spill_merge_fuzz", "widen_perf",
    )},
    **{("parser", name, "test"): name + "_harness" for name in (
        "csv_error_absorption_test", "excel_test", "happy_path_test", "sanitize_test", "testutil", "xml_test",
    )},
    ("simd-doc", "parser_perf", "test"): "parser_perf_harness",
    ("doc", "doc", "lib"): "unit_harness",
    ("simd-doc", "simd_doc", "lib"): "unit_harness",
    ("parser", "parser", "lib"): "unit_harness",
    ("parser", "flow-parser", "bin"): "cli_harness",
    ("agent", "agent", "lib"): "unit_harness",
    ("control-plane-api", "control_plane_api", "lib"): "unit_harness",
    ("control-plane-api", "catalog_tests", "test"): "catalog_tests",
    ("automations", "automations", "lib"): "unit_harness",
    ("automations", "test_fibonacci", "test"): "fibonacci_harness",
    ("billing-types", "freeze", "test"): "freeze_harness",
    ("billing-types", "invoices", "test"): "invoices_harness",
    ("billing-types", "provider", "test"): "provider_test",
    ("catalog-stats", "client", "test"): "client_harness",
    ("coroutines", "coroutines", "lib"): "coroutines_test",
    ("oauth-server", "config", "test"): "config_test",
    ("proto-flow", "regression", "test"): "regression_test",
    ("sources", "schema_generation", "test"): "schema_generation_test",
    **{("json", name, "test"): name for name in ("draft2019_tests", "draft2019_format_tests",
                                         "draft2020_tests", "draft2020_format_tests")},
    **{("validation", p.stem, "test"): p.stem for p in (ROOT / "crates/validation/tests").glob("*.rs")
       if p.stem != "common"},
}

MUSL_PACKAGES = (
    "connector-init", "connector-guest-init", "capture-python", "derive-python", "derive-typescript",
    "materialize-python", "parser",
)


def triple(arch, libc):
    return f"{arch}-apple-darwin" if libc == "darwin" else f"{arch}-unknown-linux-{libc}"


@cache
def build_units(arch, libc, tests=False, docs=False):
    target = triple(arch, libc)
    packages = MUSL_PACKAGES if libc == "musl" else GNU_PACKAGES
    args = ["cargo", "test" if tests or docs else "build", "--locked", "--target", target, "-Z", "unstable-options", "--unit-graph"]
    if docs:
        args.extend(["--workspace", "--doc"])
    elif tests:
        args.extend(["--workspace", "--lib", "--tests"])
    else:
        for package in packages:
            args.extend(["-p", package])
    if libc == "musl":
        args.append("--bins")
    graph = subprocess.check_output(args, cwd=ROOT, env={**os.environ, "RUSTC_BOOTSTRAP": "1"})
    return json.loads(graph)["units"]


def selected_dependencies(units, indices=None):
    sections = {"dependencies": defaultdict(set), "build-dependencies": defaultdict(set)}
    for i in range(len(units)) if indices is None else indices:
        unit = units[i]
        if not unit["pkg_id"].startswith("path+") or unit["mode"] == "run-custom-build":
            continue
        table = "build-dependencies" if "custom-build" in unit["target"]["kind"] else "dependencies"
        for edge in unit["dependencies"]:
            dep = units[edge["index"]]
            if not dep["pkg_id"].startswith("path+"):
                package = dep["pkg_id"].rsplit("#", 1)[1]
                sections[table][package].update(dep["features"])
    return sections


def manifest(libc, sections):
    name = {"gnu": "stack-resolution", "musl": "connector-init-resolution", "wasm": "flow-web-resolution"}[libc]
    lines = ['[workspace]', 'resolver = "2"', '', '[package]', f'name = "{name}"',
             'version = "0.0.0"', 'edition = "2024"']
    for table, packages in sections.items():
        if not packages:
            continue
        lines.extend(["", f"[{table}]"])
        for package, features in sorted(packages.items()):
            crate, version = package.rsplit("@", 1)
            alias = crate + "-" + re.sub(r"[^a-zA-Z0-9]", "_", version)
            lines.append(f'{alias} = {{ package = "{crate}", version = "={version}", '
                         f'default-features = false, features = {json.dumps(sorted(features))} }}')
    patches = tomllib.loads((ROOT / "Cargo.toml").read_text())["patch"]["crates-io"]
    used = {spec.rsplit("@", 1)[0] for section in sections.values() for spec in section}
    selected = sorted(used.intersection(patches))
    if selected:
        lines.extend(["", "[patch.crates-io]"])
        for crate in selected:
            fields = ", ".join(f"{key} = {json.dumps(value)}" for key, value in patches[crate].items())
            lines.append(f"{crate} = {{ {fields} }}")
    return "\n".join(lines) + "\n"


def package_name(unit):
    return Path(unit["pkg_id"].split("#")[0]).name


def local_target(unit, libc):
    crate = package_name(unit)
    if "bin" in unit["target"]["kind"]:
        return unit["target"]["name"]
    if libc == "musl":
        return crate + "_musl"
    if crate in {"agent", "runtime-sidecar", "flowctl", "capture-python", "derive-python",
                 "derive-typescript", "materialize-python", "dekaf", "data-plane-controller",
                 "oidc-discovery-server"}:
        return crate + "_lib"
    return crate


def attributes(units, unit, index, local_label):
    deps, macros, aliases = [], [], {}
    for edge in unit["dependencies"]:
        dep = units[edge["index"]]
        # Cargo makes package binaries available to integration tests through
        # CARGO_BIN_EXE_*. A harness that launches one must declare it as data.
        if dep["mode"] == "run-custom-build" or "bin" in dep["target"]["kind"]:
            continue
        if dep["pkg_id"].startswith("path+"):
            label = local_label(edge["index"])
        else:
            crate, version = dep["pkg_id"].rsplit("#", 1)[1].rsplit("@", 1)
            label = f"@{index}//:{crate}-{version}"
        (macros if "proc-macro" in dep["target"]["kind"] else deps).append(label)
        if dep["target"]["name"] != edge["extern_crate_name"]:
            aliases[label] = edge["extern_crate_name"]
    return dict(deps=list(dict.fromkeys(deps)), proc_macro_deps=list(dict.fromkeys(macros)),
                aliases=aliases, crate_features=unit["features"])


def key(unit, libc):
    return f"crates/{package_name(unit)}:{local_target(unit, libc)}"


def label(key):
    package, target = key.split(":")
    return "//" + (package if package.endswith("/" + target) else key)


def target_attributes(units, libc):
    return {
        key(unit, libc): attributes(units, unit, "musl_index" if libc == "musl" else "crate_index",
                                    lambda i: label(key(units[i], libc)))
        for unit in units if unit["pkg_id"].startswith("path+") and "custom-build" not in unit["target"]["kind"]
    }


def harness_name(package, name, kind):
    if kind == "test" and (package == "disk-daemon" or (package, name) in {
        ("dekaf", "e2e"), ("materialize-consistency", "scenarios"),
        ("connector-vmm-tests", "kvm"), ("connector-vmm-tests", "launcher"),
        ("connector-vmm-tests", "platform"),
    }):
        # The default profile builds and lists these binaries. Dedicated profiles run them.
        return name + "_inventory_test"
    if (package, name, kind) in TEST_HARNESSES:
        return TEST_HARNESSES[package, name, kind]
    if kind == "bin":
        return name.replace("-", "_") + "_bin_test"
    return name + "_integration_test" if kind == "test" else "lib_test"


def add_tests(units, targets):
    # Only carry dependencies reachable from supported harnesses into Bazel.
    # Cargo still resolves features in the same workspace context as nextest.
    roots = {}
    for i, u in enumerate(units):
        if u["mode"] == "test" and u["pkg_id"].startswith("path+"):
            roots[i] = harness_name(package_name(u), u["target"]["name"], u["target"]["kind"][0])

    @cache
    def test_library(i):
        u = units[i]
        base = key(u, "gnu")
        attrs = attributes(units, u, "crate_index", test_library)
        normal = targets.get(base)
        if normal is None:
            targets[base] = attrs
            return label(base)
        if all(set(attrs[k]).issubset(normal[k]) for k in ("deps", "proc_macro_deps", "crate_features")) and all(
            normal["aliases"].get(k) == v for k, v in attrs["aliases"].items()
        ):
            return label(base)
        # A changed child library also changes its parent's Rust type identity.
        # Route the entire affected path through the test graph.
        variant = base + "_for_test"
        targets[variant] = attrs
        return label(variant)

    reachable = set()
    def visit(i):
        if i not in reachable:
            reachable.add(i)
            for edge in units[i]["dependencies"]:
                if "bin" not in units[edge["index"]]["target"]["kind"]:
                    visit(edge["index"])

    # Wrapped unit harnesses inherit their crate's dependencies. Resolve the
    # corresponding build unit, including CLI binaries launched by integration tests.
    wrapped = {
        (units[i]["pkg_id"], units[i]["target"]["name"], tuple(units[i]["target"]["kind"]))
        for i, name in roots.items()
        if units[i]["target"]["kind"][0] in ("lib", "cdylib")
        or (units[i]["target"]["kind"] == ["bin"] and name.endswith("_harness"))
    }
    for i, u in enumerate(units):
        identity = (u["pkg_id"], u["target"]["name"], tuple(u["target"]["kind"]))
        if u["mode"] == "build" and u["platform"] and identity in wrapped:
            test_library(i)
            visit(i)

    for i, name in roots.items():
        visit(i)
        u = units[i]
        targets[f"crates/{package_name(u)}:{name}"] = attributes(units, u, "crate_index", test_library)
    for i, u in enumerate(units):
        if u["mode"] != "doctest" or not u["pkg_id"].startswith("path+"):
            continue
        # rustdoc links the workspace crate and its dev-dependencies.
        attrs = attributes(units, u, "crate_index", test_library)
        crate_index, = {
            edge["index"] for edge in u["dependencies"]
            if units[edge["index"]]["pkg_id"] == u["pkg_id"]
            and units[edge["index"]]["target"]["kind"] == u["target"]["kind"]
            and units[edge["index"]]["mode"] == "build"
        }
        attrs["crate"] = test_library(crate_index)
        attrs["deps"].remove(attrs["crate"])
        # rules_rust inherits these edges and aliases from the documented library.
        inherited = attributes(units, units[crate_index], "crate_index", test_library)
        for field in ("deps", "proc_macro_deps"):
            attrs[field] = [dep for dep in attrs[field] if dep not in inherited[field]]
        if any(inherited["aliases"].get(dep) != alias for dep, alias in attrs.pop("aliases").items()):
            raise SystemExit(f"{package_name(u)}: doctest needs a dev-dependency alias")

        targets[f"crates/{package_name(u)}:doc_test"] = attrs
        visit(i)
    return selected_dependencies(units, sorted(reachable))


def update(path, content, check):
    if path.exists() and path.read_bytes() == content:
        return
    if check:
        raise SystemExit(f"{path.relative_to(ROOT)} needs regeneration")
    path.write_bytes(content)


def format_targets():
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version=1"], cwd=ROOT))
    result = {}
    for package in metadata["packages"]:
        root = Path(package["manifest_path"]).parent
        groups = defaultdict(set)
        for target in package["targets"]:
            groups[target["edition"]].add(str(Path(target["src_path"]).relative_to(root)))
        if package["name"] in ("proto-flow", "proto-gazette", "proto-grpc"):
            included = re.findall(r'include!\("([^"]+)"\)', (root / "src/lib.rs").read_text())
            groups[package["edition"]].update("src/" + source for source in included)
        result[str(root.relative_to(ROOT))] = {edition: sorted(paths) for edition, paths in groups.items()}
    return result


def resolve(libc, check):
    def inputs(arch):
        units = build_units(arch, libc)
        deps = selected_dependencies(units)
        targets = target_attributes(units, libc)
        if libc == "gnu":
            # An explicit --doc also selects libraries with doctest = false.
            for graph in (build_units(arch, libc, tests=True), build_units(arch, libc, docs=True)):
                for table, packages in add_tests(graph, targets).items():
                    for package, features in packages.items():
                        deps[table][package].update(features)
        return deps, targets

    deps, targets = inputs("aarch64")
    if (deps, targets) != inputs("x86_64"):
        raise SystemExit(f"{libc}: architecture-specific direct dependencies require target-specific tables")
    directory = ROOT / ("grouped" if libc == "gnu" else "musl")
    write_manifest(libc, deps, directory, f"aarch64-unknown-linux-{libc}", check)
    return targets


def macos_overrides(targets):
    """Return the GNU targets' attributes that Cargo resolves differently for macOS.

    flowctl's macOS release builds the GNU targets for Apple platforms. Cargo
    drops Linux-only dependencies there, and the features they enabled.
    """
    def attrs(arch):
        units = build_units(arch, "darwin")
        return {
            key(u, "gnu"): attributes(units, u, "crate_index", lambda i: label(key(units[i], "gnu")))
            for u in units if u["pkg_id"].startswith("path+") and "custom-build" not in u["target"]["kind"]
        }
    darwin = attrs("aarch64")
    if darwin != attrs("x86_64"):
        raise SystemExit("darwin: architecture-specific direct dependencies require target-specific tables")
    overrides = {}
    for k, macos in darwin.items():
        linux = targets.get(k)
        if linux is None:
            continue
        changed = {field: macos[field] for field in macos if macos[field] != linux[field]}
        if changed:
            overrides[k] = changed
    return overrides


def auditable_packages(units):
    """Describe each binary's packages as cargo-auditable's .dep-v0 JSON does."""
    def package(unit):
        source, spec = unit["pkg_id"].split("#", 1)
        # Cargo omits a path package's name when it matches its directory.
        name, version = spec.rsplit("@", 1) if "@" in spec else (None, spec)
        if source.startswith("path+"):
            name, source = package_name(unit), "local"
        elif source == "registry+https://github.com/rust-lang/crates.io-index":
            source = "crates.io"
        else:
            source = source.split("+", 1)[0]
        return (name, version, source)

    def build_time(unit):
        kind = unit["target"]["kind"]
        return "proc-macro" in kind or "custom-build" in kind

    described = {}
    for root, unit in enumerate(units):
        if unit["target"]["kind"] != ["bin"] or not unit["pkg_id"].startswith("path+"):
            continue
        edges, runtime, stack, seen = defaultdict(set), set(), [(root, True)], set()
        while stack:
            index, is_runtime = stack.pop()
            if (index, is_runtime) in seen:
                continue
            seen.add((index, is_runtime))
            node = package(units[index])
            if is_runtime:
                runtime.add(node)
            edges[node]
            for edge in units[index]["dependencies"]:
                dep = units[edge["index"]]
                if package(dep) != node:
                    edges[node].add(package(dep))
                stack.append((edge["index"], is_runtime and not build_time(dep)))
        order = sorted(edges)
        position = {node: i for i, node in enumerate(order)}
        packages = []
        for node in order:
            entry = {"name": node[0], "version": node[1], "source": node[2]}
            if node not in runtime:
                entry["kind"] = "build"
            if edges[node]:
                entry["dependencies"] = sorted(position[dep] for dep in edges[node])
            if node == package(unit):
                entry["root"] = True
            packages.append(entry)
        described[unit["target"]["name"]] = json.dumps(
            {"packages": packages, "format": 1}, separators=(",", ":"))
    return described


def resolve_wasm(check):
    triple = "wasm32-unknown-unknown"
    graph = subprocess.check_output(
        ["cargo", "test", "--locked", "-p", "flow-web", "--test", "web",
         "--target", triple, "-Z", "unstable-options", "--unit-graph"],
        cwd=ROOT, env={**os.environ, "RUSTC_BOOTSTRAP": "1"})
    units = json.loads(graph)["units"]

    def wasm_key(unit):
        package = package_name(unit)
        target = "web_harness" if unit["mode"] == "test" else package + "_wasm"
        return f"crates/{package}:{target}"

    targets = {}
    for unit in units:
        if not unit["pkg_id"].startswith("path+") or "custom-build" in unit["target"]["kind"]:
            continue
        attrs = attributes(units, unit, "wasm_index", lambda i: label(wasm_key(units[i])))
        attrs["edition"] = unit["target"]["edition"]
        attrs["version"] = unit["pkg_id"].rsplit("#", 1)[1].split("@")[-1]
        targets[wasm_key(unit)] = attrs
    write_manifest("wasm", selected_dependencies(units), ROOT / "wasm", triple, check)
    return targets


def write_manifest(libc, deps, directory, triple, check):
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        (root / "src").mkdir()
        (root / "src/lib.rs").touch()
        if deps["build-dependencies"]:
            (root / "build.rs").write_text("fn main() {}\n")
        (root / "Cargo.toml").write_text(manifest(libc, deps))
        (root / "Cargo.lock").write_bytes((ROOT / "Cargo.lock").read_bytes())
        subprocess.run(["cargo", "metadata", "--format-version=1", "--filter-platform",
                        triple], cwd=root, stdout=subprocess.DEVNULL, check=True)
        for name in ("Cargo.toml", "Cargo.lock"):
            update(directory / name, (root / name).read_bytes(), check)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    targets = resolve("gnu", args.check)
    # A binary built for both libcs keeps its name for GNU and takes a suffix for
    # musl. Binaries are never dependencies, so no other entry names the key.
    for musl_key, musl_attrs in resolve("musl", args.check).items():
        targets[musl_key + "_musl" if musl_key in targets else musl_key] = musl_attrs
    targets.update(resolve_wasm(args.check))
    data = '"""Generated by tools/bazel/resolve.py."""\n\nCARGO_TARGETS = ' + json.dumps(targets, indent=4, sort_keys=True) + "\n"
    tests = set()
    for u in build_units("aarch64", "gnu", tests=True) + build_units("aarch64", "gnu", docs=True):
        if not u["pkg_id"].startswith("path+") or u["mode"] not in ("test", "doctest"):
            continue
        package = package_name(u)
        name = "doc_test" if u["mode"] == "doctest" else harness_name(package, u["target"]["name"], u["target"]["kind"][0])
        target = name.removesuffix("_harness") + "_test" if name.endswith("_harness") else name
        test = f"//crates/{package}:{target}"
        if test in tests:
            raise SystemExit(f"Multiple Cargo harnesses mapped to {test}")
        tests.add(test)
    tests = sorted(tests)
    data += "\nCARGO_TESTS = " + json.dumps(tests, indent=4) + "\n"
    data += "\nMACOS_OVERRIDES = " + json.dumps(macos_overrides(targets), indent=4, sort_keys=True) + "\n"
    update(ROOT / "tools/bazel/cargo_targets.bzl", data.encode(), args.check)
    described = {}
    for libc in ("gnu", "musl"):
        for arch in ("aarch64", "x86_64"):
            packages = auditable_packages(build_units(arch, libc))
            described.update({f"{arch}-{libc}:{name}": value for name, value in packages.items()})
    data = '"""Generated by tools/bazel/resolve.py."""\n\nAUDITABLE_PACKAGES = ' + json.dumps(described, indent=4, sort_keys=True) + "\n"
    update(ROOT / "tools/bazel/auditable_packages.bzl", data.encode(), args.check)
    data = '"""Generated by tools/bazel/resolve.py."""\n\nFORMAT_TARGETS = ' + json.dumps(format_targets(), indent=4, sort_keys=True) + "\n"
    update(ROOT / "tools/bazel/format_targets.bzl", data.encode(), args.check)

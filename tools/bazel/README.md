# Local stack build

`//:stack` assembles the eight project executables under
`bazel-bin/stack-bin`. See [local stack setup](../../local/README.md#building-the-local-stack)
for VM prerequisites and service restarts.

The Rust BUILD files own source sets, build scripts, native libraries, and
compile-time data. `resolve.py` reads Cargo's locked unit graphs for GNU
production builds, GNU workspace tests, the five static musl binaries, and the flow-web WASM tests.
It checks that ARM64 and x86-64 agree on the selected dependencies and features.
The generator inventories Cargo test and doctest units. `TEST_HARNESSES` maps
custom fixtures to their targets. Other units use the names in `harness_name`.
The generator follows dev-dependencies and renamed imports. It emits separate
test libraries when the workspace test graph needs additional features or a
dependency's test variant.

After a Cargo dependency or target change, run `python3 tools/bazel/resolve.py`
with Cargo 1.100.0. Review the generated Starlark, manifests and lockfiles in
`grouped/`, `musl/`, and `wasm/`, and add BUILD rules for new first-party crates.
Use `--check` to verify the generated files. After changing SQLx queries, run
`mise run build:sqlx-prepare`. It updates prepared metadata and indexes the
files by crate and source directory. The agent, control-plane API, and data-plane controller keep
additional unit-test queries in their package-local `.sqlx/` directories.
Their production libraries use the workspace query cache. `python3 tools/bazel/sqlx_inputs.py --check`
verifies that index. For Rust FFI changes, regenerate the checked-in C header
using the bindings crate's Cargo build script. Gazelle supplies the Go rules.

## Platform checks

Initialize submodules before running the tests. The JSON crate compiles fixtures
from its pinned JSON Schema Test Suite. On a provisioned dev VM, run:

```sh
mise run bootstrap:submodules
git lfs pull --include='crates/json/benches/testdata/*'
mise exec -- bazel build //:platform_binaries
mise exec -- bazel test //:platform_checks
mise exec -- bazel test --config=go-ci //go/...
```

First-party Rust compilations deny warnings. Native links use the Ubuntu
`mold` package installed by `bootstrap:apt-packages-ci-extra` through the C++
toolchain. WebAssembly uses the Rust toolchain's WebAssembly linker.

Keeping the Go race and vet configuration on the Go invocation allows the
other checks to share the normal developer build configuration. The Go
configuration runs each package five times. Gazette's etcd fixture gets its
pinned executable through runfiles. Bindings, flow, and shuffle also receive
flowctl and connector-init and use the VM's Docker daemon.

`//:cargo_graph_freshness_test` checks the resolver manifests, lockfiles, Cargo
targets and rustfmt inventory with the pinned Cargo. It uses the host Cargo
registry and Git cache and may fetch missing dependencies. The SQLx ownership
check, `//:sqlx_inputs_freshness_test`, reads source and metadata from runfiles.
Both are part of `//:platform_checks`.

`//:platform_checks` also collects per-crate rustfmt checks, the Rust unit and
integration tests and workspace doctests listed in `CARGO_TESTS`, the flow-web
tests in Chrome and Firefox, pgTAP, SQLx metadata
validation, the flowctl schema comparison, and three catalog tests. Run any
member directly, for example:

```sh
mise exec -- bazel test //crates/automations:fibonacci_test
mise exec -- bazel test //crates/validation:unit_test //crates/json:doc_test
```

DB tests start private Supabase Postgres containers. Bigtable tests start
their own emulator and create the three catalog stats tables. The pinned
Supabase CLI selects its images by version and `with-bigtable.sh` pins the
emulator image by digest, so Bazel caches these results like other tests. The agent's `unit_db_test` reserves one worker for
cases that reset the seeded database. Seven more workers run SQLx cases against
per-case databases on the same Postgres instance. Its `unit_local_test` runs
fixture-free cases across four shards. Control-plane API SQLx cases also
migrate their own database. Bigtable writers clear their own row-key prefixes.
The API's `unit_db_test` runs up to eight case processes against one fixture.
`unit_local_test` distributes the remaining cases across four fixture-free
shards of the same binary. `_FIXTURE_FILTERS` in the API BUILD file selects
cases that need the services. Nextest runs API cases in its default pool.
The service-kit unit target also uses four fixture-free shards. Each case
gets a separate process and the default nextest two-minute limit.
SOPS and the repository's test key are declared runtime inputs. The SQLx test
describes each checked-in query against the migrated schema. Cargo's workspace
prepare check also discovers new queries in crates still awaiting Bazel coverage.

The `doc` and `simd-doc` test harnesses embed the JSON corpora at compile time.
Git LFS supplies five of these files, matching the platform CI checkout. Parser
CLI tests launch the native `//crates/parser:flow-parser` executable from
runfiles. The happy-path test discovers all `valid*` example files at runtime.

Runtime and connector integration tests run from their Cargo package directory.
The split, sync-now, shuffle and broker round-trip tests start private instances
of the Bazel-built Gazette broker and pinned etcd. Temporary databases live in
Bazel's test directory, with short Unix socket paths under `/tmp`. Python
connector fixtures use the dev VM's `python3`. The runtime and connector unit
targets that inspect and start Docker images run locally on each invocation.
They require the host daemon and the Bazel-built musl `flow-connector-init`.

For example, run the broker-backed split cases and the connector wire protocol
tests independently:

```sh
mise exec -- bazel test //crates/runtime-next:split_e2e_test //crates/connector:e2e_test
```

The catalog tests build Docker images from the Bazel musl executables, use
private image tags, and share their assertions with the mise task. They require
Docker, the external base images and disk space for concurrent connectors.
Catalog databases use Bazel's test scratch directory, with a short alias under
`/tmp` for Unix sockets. Set `--test_env=FLOW_CATALOG_SCRATCH_PARENT=/absolute/path`
to select a different Docker-accessible filesystem.

The native suite follows the default nextest profile in `.config/nextest.toml`.
Dekaf e2e, materialization consistency scenarios, and disk-daemon integration
tests have dedicated profiles. Their `*_inventory_test` targets compile and
list cases. The platform suite executes the library and CLI unit tests. Each library selected by CI's explicit `cargo test --doc` has a
`doc_test` target, including libraries with `doctest = false` and libraries
that currently have zero examples. Browser tests
run separately from flow-web's native harnesses.

Bazel caches each test action, including individual shards. The integration and
fixture wrappers launch each libtest case in its own process. The mise workflow
applies nextest's scheduling policies across the workspace.

## Release builds

`//release:binaries` names the executables a platform release ships for one
architecture. Build them with the release configuration:

```sh
mise exec -- bazel build --config=release //release:binaries
```

Each Rust executable carries a `.dep-v0` section listing its packages, as
`cargo auditable` builds do, which image scanners read. `resolve.py` generates
the lists in `auditable_packages.bzl` from the units Cargo resolves for each
binary and architecture.

The configuration matches Cargo's release profile: opt-level 3, thin LTO and
no debug info. It stamps `git describe` from `workspace-status.sh` into crates
whose `rustc_env` uses `FLOW_VERSION` from `cargo.bzl`, and into Go's
`mainboilerplate` version. Other crates see `FLOW_VERSION=dev`, so a crate
that starts reading the version must declare it to be stamped.

Musl builds compile bundled C with `musl-gcc`, as Cargo's `cc` crate does,
through crate annotations in `MODULE.bazel`.

## rust-analyzer

rules_rust configures rust-analyzer to discover crates and check on save through
Bazel, with no Cargo build:

```sh
mise exec -- bazel run @rules_rust//tools/rust_analyzer:setup -- vscode
```

Discovery and check-on-save run in their own Bazel server. `.bazelrc` gives every
build the JSON error format they use, so both share cached actions and a crate
saved in the editor is already built for the terminal, and the reverse. A
rules_rust patch in `patches/` renders those diagnostics for the terminal.

## SQLx prepared queries

`mise run build:bazel-sqlx-prepare` regenerates `.sqlx/` without Cargo. It starts
a private, migrated Postgres and runs `sqlx-prepare.sh`. The script builds the
query crates with `--define=sqlx_prepare=1`, which hands their compiles an env file
naming the database and an output directory, and macros write each query they
check. Production code prepares into the workspace `.sqlx`. Tests of the agent,
control-plane API and data-plane controller prepare into their own crate's.

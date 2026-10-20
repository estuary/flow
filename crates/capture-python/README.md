# capture-python

Runs a user-authored Python capture: a directory of code written with the
Estuary CDK, which is lifted into a first-party connector once demand is proven.

`validation::custom` rewrites a capture's `endpoint.python` into an image
connector (`ghcr.io/estuary/capture-python`) whose config is a
`python_connector::ProjectConfig`: the user's `config` plus a `_python`
sentinel holding `files` (the project, and its `uv.lock` if it lists one) and
the `spec` its model declares. An absent schema stays absent, and this
connector resolves it to its own default. The capture's name is that of each
request which runs user code (`NAME_POINTERS`).

## The project

A project is its listed `files`. The capture's directory is the final component
of its name, verbatim (`acmeCo/source-acme` has `source-acme/`), and its
`__init__.py` exports a `Connector`. A `pyproject.toml` declares its
dependencies, including the CDK. Its modules import one another relatively:
the directory is loaded by path as a package of a fixed name
(`python_connector::load_task_py`), so it needn't be a Python identifier.

## Entry points

- [`run`](src/lib.rs) — the protocol loop, of `proto_flow::capture` messages,
  shaped as derive-python's. Spec is answered from the declared `spec`
  (`spec_response`) without staging anything. Discover, Validate, and Apply
  are answered in the loop (`unary`), which breaks upon an Open. Each stages
  the project with its generated module and generated entry point
  (`flow_generated/main.py`, which runs `Connector().serve()`).
  `strip_sentinels` removes `_python` from each of the request's
  configurations, including `lastCapture` and `sealedConfig`, so user code
  never sees it. Then:
  - Discover, Validate, and Apply are each a **unary** invocation (`invoke`):
    the user's program is spawned, given the one request, and must write
    exactly one response line before exiting. A Validated response gains the
    generated module.
  - Open **hands off** (`python_connector::Staged::hand_off`): stdout is
    inherited, and the Open and the remainder of stdin are pumped to the
    child. Its exit status is the session's, so a failed capture fails its
    shard.
  - The user's program inherits stderr, so its own logs (and its final error)
    reach the runtime as it emits them. `main` exits with a failed program's
    code without logging an error of its own.
- Each request stages and installs the project anew
  (`python_connector::Install::of_request`), as derive-python does. Only
  Validate installs the `dev` group, which runs the project's pyright.
- `starter_validated` — a Validate of a project having listed files which don't
  exist yet (`null` in the sentinel) is answered without running user code:
  starters of those files (a working single-file capture as the entry, the
  `python_connector::starter_manifest` `pyproject.toml`, none of a lock, or
  else empty) and the generated module.
- `generated_module_py` — the module generated for the capture's name (for
  `acmeCo/source-acme`, `acmeCo.source_acme` under `flow_generated/python/`, on
  the PYTHONPATH): `EndpointConfig` (`python_connector::endpoint_config_py`),
  `ResourceConfig` (`resource_config_py`), and `SPEC`, a CDK `ConnectorSpec`
  of the declared spec.

## Non-obvious details

- **Spec never runs user code**, and has no resource path pointers: the
  connector returns each binding's path (in Validated and Discovered).
- **An absent `resourceConfigSchema` is the CDK's stock `ResourceConfig`**: Spec
  answers its schema, and the generated `ResourceConfig` is
  `common.ResourceConfig`. A declared schema must be an object, and generates
  a `common.BaseResourceConfig` subclass, with a `path()` of its
  `x-schema-name` (if any) and `x-collection-name` properties where they're
  unambiguous, and otherwise none (the escape hatch). Its fields never shadow
  `path()`, `PATH_POINTERS`, or `meta_`. CDK helpers typed by the stock
  `ResourceConfig` (such as `open_binding`) want the default.
- **Generated types are the garden path.** User code may use its own types
  instead, which aren't checked against the declared schemas. A connector's
  `spec()` returns `SPEC`, which is dead code under this shim, but makes a
  lifted connector complete.
- **Validate** type-checks with the project's own pyright (from its `dev`
  dependency group, which must have it, and its configuration). Projects need
  `extraPaths = ["flow_generated/python"]` for pyright to resolve the generated
  module, as the starter sets.
- **The CDK** is a dependency of the user's `pyproject.toml`. The starter pins
  `python_connector::CDK_DEPENDENCY`, the CDK against which this
  connector is tested. `examples/capture-python` is the multi-file reference project.
- **The starter `pyproject.toml` type-checks in pyright's `standard` mode**, and
  not the `strict` of every other starter. This is transitional, until the CDK
  is clean under `strict`, and `starter` marks the override to delete.
- **No webhooks yet**: the image declares no public port.

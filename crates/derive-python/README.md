# derive-python

Runs a Python derivation: a `derive` task whose `using.python` block carries
its project `files`, its `config`, and a declared `spec`. The crate is both
the Spec / Validate connector and the runtime connector (which execs the user's
code under `uv`). Shared machinery (project staging, uv locking, Pydantic and
config codegen, the entry point's loader) lives in `python-connector`.

`validation::custom` rewrites this block into an image connector whose config
is a `python_connector::ProjectConfig`: the user's `config` plus a `_python`
sentinel holding the project's `files` and declared `spec`. Only the user's
`config` reaches user code: the `_python` sentinel is always stripped.

A model having a legacy `module` is instead built as a
`python_connector::ModuleConfig`, the `{module}` shape of models which predate
`files`. This crate serves the two through separate paths:

- [`src/project/`](src/project/mod.rs) serves a project, and is described below.
- [`src/lib.rs`](src/lib.rs) and [`src/codegen/`](src/codegen/mod.rs) serve a
  legacy module. They're the connector which predates projects, and are
  frozen: a module keeps the interface it was written against, including
  `Derivation(open)` and `flush(state_patches, flushed)`. Its `run` hands the requests of a project
  (`project::is_project`) to `project::run`.

The legacy path is to be deleted once no task has a `module`. Then
`src/project/` moves to the crate root, as `src/lib.rs` and `src/codegen/`.

## The project

A project is its listed `files`. The derivation's directory is the final
component of the derived collection's name, verbatim (`acmeCo/2024-orders` has
`2024-orders/`), and its `__init__.py` exports a `Derivation`. A
`pyproject.toml` declares its dependencies. Its modules import one another
relatively: the platform loads the directory by path (see
`python_connector::load_task_py`).

## Entry points

- [`run`](src/project/mod.rs) — the protocol loop. Spec and Validate are answered in
  the loop, which breaks upon an Open. The Open hands off to
  `uv run flow_generated/main.py` (`Staged::hand_off`), and then only proxies
  stdin.
- `spec_response` — answers Spec from a `ProjectConfig`'s declared `spec`,
  without staging or running user code. A schema it omits is this connector's
  default (`resolve_spec`): a `config` which allows no properties, and a
  transform `lambda` of `{readOnly: boolean}`.
- `validate_derivation` — generates types, stages and installs the project,
  type-checks it with its own pyright (`Staged::check_types`), then
  `main.py validate`, which is handed the
  Validate request (with the user's own `config`) and calls the derivation's
  `validate` class method with a default `Validated`. It returns that
  `Validated`, as modified, with the types as `generated_files`. A project having listed files which don't exist
  yet is instead answered with starters of them (a working derivation as the
  entry, a `pyproject.toml`, none of a lock, or else empty), without running
  user code.
- [`codegen`](src/project/codegen/mod.rs) — the entry point (`main.py`), the typed
  module (documents, `EndpointConfig` / `ResourceConfig`, the `Request` and
  `Response` namespaces of protocol messages, and the generic
  `IDerivation[C, R, S]` base class), and the entry starter.

## The user's interface

- **Messages are the protocol's**, as modeled by the CDK's
  `estuary_cdk.derive.request` / `.response` and `estuary_cdk.flow`. Projects
  depend on `python_connector::CDK_DEPENDENCY`. The
  generated `Request` and `Response` namespaces expose the CDK's messages.
  `Request.Open` subclasses the CDK's `Open` with the same type defaults as
  `IDerivation`, and `Request.Read{Transform}` specializes `Read` with each
  transform's source documents. Configurations are typed in place: `C` is
  `open.collection.derivation.config` (and `validate.config`), and `R` is each
  transform's `lambdaConfig`. The CDK links each transform's `collection`,
  whether the message is inline or indirect.
- `class Derivation(IDerivation)` receives the generated `EndpointConfig` and
  `ResourceConfig` (types of `spec.configSchema` and `spec.resourceConfigSchema`),
  and a `dict` connector state. `class Derivation(IDerivation[MyConfig,
  MyResource, MyState])` declares its own types instead (the escape hatch),
  whose equivalence to the declared schemas isn't checked.
- **`Derivation` must directly subclass `IDerivation`**: `main.py` resolves `C`,
  `R`, and `S` with `types.get_original_bases`, and a Validate fails otherwise.
  Production derivations all do, so this narrow contract is kept rather than
  supporting deeper hierarchies.
- `open(cls, open: Request.Open[C, R, S]) -> tuple[Self, Response.Opened]` is an
  async class method, and the only constructor the platform calls. The
  default is `cls()`. A derivation overrides it to build its components
  (which may be awaited) and pass them to its own `__init__`. A bare
  `Request.Open` defaults to `EndpointConfig`, `ResourceConfig`, and
  `dict[str, typing.Any]`.
- `validate(cls, validate: Request.Validate[C, R], validated:
  Response.Validated)` is an async class method (no instance exists before
  Open). `main.py` fills `validated` with a default of each transform, whose
  `readOnly` is that of its resource configuration, and the derivation
  modifies it in place. Raise to fail validation.
- `flush(self, flush: Request.Flush, flushed: Response.Flushed[S])` yields
  documents, and sets `flushed.state` and `flushed.more`. An async generator
  can't also return a value, so `flushed` is an out-parameter.

## The temp project

```
<temp>/
├── pyproject.toml              # a `files` entry
├── uv.lock                     # the user's, or resolved by this request
├── 2024-orders/
│   ├── __init__.py             # exports `Derivation`
│   └── helpers.py              # a `files` entry, imported relatively
└── flow_generated/
    ├── main.py                 # generated entry; `Derivation.open`, or `validate`
    └── python/<collection path>/__init__.py
```

## Non-obvious details

- **Spec never runs user code.** It needs neither a collection nor a staged
  project, so the session doesn't stage until Validate or Open.
- **Shims don't validate `config` against its schema.** The user's declared
  types are what parse it. Parse errors are reported without input values,
  since configs carry merged secrets.
- **Locks.** `python_connector::Install::of_request` picks the install mode:
  Validate checks a listed lock, and Open installs it frozen. A project which
  lists no lock resolves its dependencies anew for each request.
- **Project root.** Validation roots a derivation's project at its
  specification's directory, so generated types sit beside its `pyproject.toml`.
- **No `deny_unknown_fields`.** A newer control plane must be able to talk to an
  older image.

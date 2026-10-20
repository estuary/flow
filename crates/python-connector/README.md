# python-connector

Shared machinery of connectors which run user-authored Python projects:
`derive-python`, and (in time) capture-python and materialize-python. It
defines what it is to be a Python connector: the shapes of its built
configuration, the layout of its project, and how a project is staged and run.
`validation` depends on it to build Python tasks. The user-facing model of a
task (`Spec`, `Files`) is `models::custom_connector`.

## Key types and entry points

- [`ProjectConfig`](src/config.rs) — the canonical built configuration: the
  user's `config`, flattened beside the `_python` (`SENTINEL`) property, which
  holds the task's [`Project`](src/config.rs) (its `files` and declared
  `spec`). Validation builds it from a model having `files`.
- [`ModuleConfig`](src/config.rs) — the frozen `{module}` shape of a
  derivation having a legacy `module`, which validation still builds so that
  images predating `ProjectConfig` keep working.
- Project layout: `MANIFEST`, `LOCK`, `RESERVED` directories, `entry(dir)`,
  and `starter_manifest(dir)` (of `src/pyproject.toml`), which depends on
  `CDK_DEPENDENCY`.
- [`Staged`](src/staged.rs) — a project staged into a temporary directory,
  from its `files` plus generated files. `Staged::install` takes an
  [`Install`](src/staged.rs) mode chosen by `Install::of_request`. A project
  which lists a `uv.lock` has it checked by Validate (`Check`) and installed
  as-is by other requests (`Frozen`). A project which doesn't list one resolves
  a fresh lock for each request (`Resolve`), which is never kept. Validate
  installs the `dev` group so that the project's own pyright runs, and other
  requests install without it. `Staged::run` (a unary invocation) and
  `Staged::hand_off` (a session) execute user code within the project's
  environment. Its stderr is inherited, and an unsuccessful exit is an
  [`Exited`](src/staged.rs) error, which a connector's `main` exits with
  without logging. Tooling output (uv, pyright) is instead the error, with
  paths relative to the project.
- [`load_task_py`](src/generated.rs) — the platform-owned entry point's loader.
  A shim stages its entry at `ENTRY` (`flow_generated/main.py`), which loads the
  task's directory `{dir}/__init__.py` **by path** as the package
  `TASK_PACKAGE` (`__flow_task__`), and runs the class it exports. The directory
  needn't be an identifier (`source-acme/`), its modules import one another
  relatively, and the fixed name can't collide with a dependency.
- [`endpoint_config_py`](src/config_types.rs) — the generated `EndpointConfig`
  of a `Spec`, of `Spec::config_schema_or_default`. A `ResourceConfig` means
  something different to each connector, which maps its own from
  `config_shape` (a configuration's Mapper and its Shape, which is always a
  class where it may be an object).
- [`pydantic`](src/pydantic/mod.rs) — maps JSON schemas into Pydantic models.
  `Mapper::for_config` maps configurations, whose literal `default`s become
  field defaults, whose `duration` / `date-time` strings become `timedelta`
  / `datetime`, and whose fields never shadow `BaseModel` attributes (such as
  `schema` or `model_config`, which are aliased). `Mapper::new` maps documents,
  which keep their wire types and names. A nested class whose name would equal
  a field of its parent takes a trailing `_` (`Credentials_`), as the field
  rebinds the name within the class body.
- Generated types use `datetime`, `typing`, and `pydantic` under private
  aliases (`_datetime`, …), which `imports_py` imports as used, so that a field
  named `typing` doesn't shadow its module. User text (descriptions, enum
  values, aliases) is rendered through escaping literal renderers.

## Non-obvious details

- **`Staged` is behind the default `staged` feature.** `validation` is built
  for WASM (by `flow-web`), and depends on this crate without it, for its
  configuration shapes and project layout.
- **The cooldown is project configuration**, not a CLI flag: the starter
  `pyproject.toml` (`starter_manifest`) sets `[tool.uv] exclude-newer = "1 day"`,
  and a user's own decides its own. A lock records its `exclude-newer` (as
  `exclude-newer-span`), and `uv lock --check` without the same setting reports
  the lock as stale, so no flag may override the project.
- **An explicit `uv.lock` in `files` is used verbatim**, after `uv lock --check`
  confirms it's current. `uv sync --frozen` with a stale lock *succeeds* and
  silently omits newly added dependencies, hence the check.
- A sync which follows a fresh or checked lock uses `--frozen` rather than
  `--locked` (which would re-resolve).
- Pyright comes from a project's `dev` dependency group, which must have it.
  `Staged::check_types` runs it on each Validate, under the project's own
  configuration and its choice of files.
- **Generated types are the garden path.** User code may parse into its own
  types instead; the platform doesn't check that they match the declared schemas.
- **Schemas are user-authored**, so mapping them returns errors rather than
  panicking.

# python-connector

Shared machinery of connectors which run user-authored Python projects:
`derive-python`, and (in time) capture-python and materialize-python. It
defines what it is to be a Python connector: the shapes of its built
configuration, and the layout of its project. `validation` depends on it to
build Python tasks. The user-facing model of a task (`Spec`, `Files`) is
`models::custom_connector`.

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
- [`pydantic`](src/pydantic/mod.rs) — maps JSON schemas into Pydantic models.

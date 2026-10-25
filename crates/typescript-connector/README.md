# typescript-connector

Shared machinery of connectors which run user-authored TypeScript projects
under Deno: `derive-typescript`, and (in time) capture-typescript and
materialize-typescript. It defines what it is to be a TypeScript connector:
the shapes of its built configuration, and the layout of its project.
`validation` depends on it to build TypeScript tasks. The user-facing model of
a task (`Spec`, `Files`) is `models::custom_connector`.

## Key types and entry points

- [`ProjectConfig`](src/config.rs) and [`ModuleConfig`](src/config.rs) —
  built configurations, as of `python-connector`
  (whose README describes them). The sentinel is `_typescript`, and a
  `ModuleConfig` has no `dependencies`.
- Project layout: `MANIFEST`, `LOCK`, `RESERVED` directories, `entry(dir)`,
  and `starter_manifest()` (`src/deno.json`).
- [`ts_types`](src/ts_types/mod.rs) — maps JSON schemas into TypeScript types.

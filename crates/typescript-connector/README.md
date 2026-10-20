# typescript-connector

Shared machinery of connectors which run user-authored TypeScript projects
under Deno: `derive-typescript`, and (in time) capture-typescript and
materialize-typescript. It defines what it is to be a TypeScript connector:
the shapes of its built configuration, the layout of its project, and how a
project is staged and run. `validation` depends on it to build TypeScript
tasks. The user-facing model of a task (`Spec`, `Files`) is
`models::custom_connector`.

## Key types and entry points

- [`ProjectConfig`](src/config.rs) and [`ModuleConfig`](src/config.rs) —
  built configurations, as of `python-connector`
  (whose README describes them). The sentinel is `_typescript`, and a
  `ModuleConfig` has no `dependencies`.
- Project layout: `MANIFEST`, `LOCK`, `RESERVED` directories, `entry(dir)`,
  and `starter_manifest()` (`src/deno.json`).
- [`Staged`](src/staged.rs) — a project staged into a temporary directory,
  from its `files` plus generated files. A project which lists a
  lock is **frozen**: every `deno` invocation uses that lock as-is. Otherwise
  Deno resolves its imports anew as it runs. `Staged::check` runs Validate's
  checks: a frozen lock must pin every import (`deno install --frozen`), then
  `deno check` of the entry point.
  `Staged::run` (a unary invocation) and `Staged::hand_off` (a session) run
  the generated entry point `ENTRY` (`flow_generated/main.ts`) under the
  connector's Deno permissions. Its stderr is inherited, and an unsuccessful
  exit is an [`Exited`](src/staged.rs) error, which a connector's `main` exits
  with without logging. Output of `Staged::check` is instead the error, with
  paths relative to the project.
- [`estuary.ts`](src/estuary.ts) (`ESTUARY_TS`) — platform types of every
  connector protocol, such as `CollectionSpec` and `RangeSpec`. A connector
  writes it at `ESTUARY_PATH` of every project, and its own protocol messages
  (such as derive-typescript's `derive.ts`) import it.
- [`config_types_ts`](src/config_types.rs) — generated `EndpointConfig` and
  `ResourceConfig` types of a `Spec`. `EndpointConfig` is of
  `Spec::config_schema_or_default`. A field having a `default` is optional, as
  applying it is the user code's job.
- [`ts_types`](src/ts_types/mod.rs) — maps JSON schemas into TypeScript types.
  `Mapper::for_config` maps configurations, and `Mapper::new` maps documents,
  hoisting each `$anchor` whose name begins with a capital into a named type.

## Non-obvious details

- **`Staged` is behind the default `staged` feature**, as of
  `python-connector`, so that `validation` builds for WASM.
- **Deno has no install step.** Unlike `python-connector`, there's no virtual
  environment or `dev` group, and `deno check` is built in. A project's mode
  is decided once, when it's staged, by whether it lists a lock.
- **A connector chooses its own Deno permissions**, and gives every run the
  same ones, so that its modules load alike for each request.
- **Generated types are the garden path.** User code may parse into its own
  types instead; the platform doesn't check that they match the declared schemas.

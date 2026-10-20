# derive-typescript

Runs a TypeScript derivation: a `derive` task whose `using.typescript` block
carries its project `files`, a user `config`, and a declared `spec`. The crate is both
the Spec and Validate connector (type-checks the user's module under Deno, runs
its `validate`, and returns generated files) and the runtime connector (execs
the module under `deno run`). It builds the
`ghcr.io/estuary/derive-typescript:stable` image
(`docker/derive-typescript.Dockerfile`). Machinery shared with other
TypeScript connectors, such as built configurations and the staged Deno
project, is in `typescript-connector`.

`validation::custom::derive_typescript_connector` rewrites the block into an
image connector, so the image tag a task resolves to is chosen there, not here.

A model having a legacy `module` is instead built as a
`typescript_connector::ModuleConfig`, the `{module}` shape of models which
predate `files`. This crate serves the two through separate paths:

- [`src/project/`](src/project/mod.rs) serves a project, and is described below.
- [`src/lib.rs`](src/lib.rs) and [`src/codegen/`](src/codegen/mod.rs) serve a
  legacy module. They're the connector which predates projects, and are
  frozen: a module keeps the interface it was written against, including
  `new Derivation(open)` and `flush(statePatches)`. Its `run` hands the
  requests of a project (`project::is_project`) to `project::run`.

The legacy path is to be deleted once no task has a `module`. Then
`src/project/` moves to the crate root, as `src/lib.rs`, `src/codegen/`, and
`src/derive.ts`.

## Configuration

The connector config is a `typescript_connector::ProjectConfig`: the user's
`config` at the top level, plus a `_typescript` sentinel holding the project's
`files` and its declared `spec` ([`parse_config`](src/project/mod.rs)). Only the
user's `config` reaches user code: the `_typescript` sentinel is always stripped.
Schemas that `spec` omits use the default of a derivation (`resolve_spec`):
a `config` which allows no properties, and a `lambda` of `{readOnly: boolean}`.

A project is its listed `files`. The derivation's directory is the final
component of the derived collection's name, verbatim (`acmeCo/orders` has
`orders/`), and its `mod.ts` exports a `Derivation`. A `deno.json` maps
`flow/` to `./flow_generated/typescript/`, through which modules import their
generated types. Modules of the directory import one another relatively.

A listed `deno.lock` pins the project's dependencies: Validate and Open run
`--frozen` under it. A project which lists no lock has none. Deno resolves its
imports anew for each Validate and each start of the task. A listed lock which
doesn't exist yet has no starter, as the user creates it with `deno install`.
The starter `deno.json` (`typescript_connector::starter_manifest`)
has a one-day `minimumDependencyAge`, which shapes every fresh resolution.

## The derivation's interface

- **Messages are the protocol's.** [`derive.ts`](src/project/derive.ts) is a static
  file written to `flow_generated/typescript/derive.ts` of every project (and
  returned among Validate's generated files). It imports the platform's types
  from `estuary.ts` (`typescript_connector::ESTUARY_TS`), which is written
  beside it. It mirrors the CDK's `estuary_cdk.derive` models of Python. `main.ts`
  links each transform's `collection` (`linkTransforms`), whether the message
  is inline or indirect, and an omitted `lambdaConfig` is `{}`.
- `Derivation` (required) extends the generated
  `IDerivation<C = EndpointConfig, R = ResourceConfig, S = unknown>`. Its
  `config` is `open.collection.derivation.config`, and `R` is each
  transform's `lambdaConfig`. `EndpointConfig` and `ResourceConfig` are
  generated from `spec.configSchema` and `spec.resourceConfigSchema`; fields
  having a `default` are optional. Configurations are typed, not validated
  against their declared schema.
- **A derivation is constructed through `static async open(open)`**, which
  returns the derivation and its `Opened`, and is the only constructor the
  platform calls. The default is `new this()`, and a derivation overrides it to
  build its components (which may be awaited) and pass them to its own
  constructor. `static async validate(validate, validated)` checks the
  derivation as it's published (throw to fail), and modifies `validated` in
  place. `main.ts` fills it with each transform's `readOnly`, and checks that
  one entry per transform remains.
- Transform methods take `read: Read<Source...>`.
- `flush(flush: Flush): Promise<FlushResponse<S> | Document[]>`, where
  `FlushResponse<S>` is the protocol's `Flushed<S>` plus `published`
  documents. A bare `Document[]` publishes and ends the derivation's
  participation in the transaction.

## Entry points

- [`run`](src/project/mod.rs) — the protocol loop. Spec and Validate are answered in
  the loop, which breaks upon an Open. The Open's derivation config is
  replaced with the user config, and it hands off to
  `deno run flow_generated/main.ts` (`Staged::hand_off`), which only proxies
  stdin after that.
- [`spec_response`](src/project/mod.rs) — Spec, answered from a `ProjectConfig`'s
  declared `spec` without loading the module.
- [`validate_derivation`](src/project/mod.rs) — generates types, checks the project
  (`typescript_connector::Staged::check`: a listed lock must pin every
  import, and the project must type-check), then runs `main.ts validate`, which is handed the Validate request (with the user's
  own `config`). It returns the derivation's `Validated` with its
  generated types. A project having listed files which don't exist yet is
  instead answered with starters of them (a working derivation as the entry,
  a `deno.json`, none of a lock, or else empty), without running user code.
- [`codegen`](src/project/codegen/mod.rs) — the typed `IDerivation` module (whose
  configuration types are `typescript_connector::config_types_ts`), `main.ts`,
  and the entry starter.

## The temp project

```
<temp>/
├── deno.json                # a `files` entry, mapping `flow/`
├── orders/
│   ├── mod.ts               # exports `Derivation`
│   └── helpers.ts           # a `files` entry, imported relatively
└── flow_generated/
    ├── main.ts              # generated; imports ../orders/mod.ts by path
    └── typescript/
        ├── estuary.ts       # platform types, imported by derive.ts
        ├── derive.ts        # protocol types, imported by <collection>.ts
        └── <collection>.ts
```

## Non-obvious details

- **Spec never loads the module**, so a session's Spec is cheap and the module
  needs no Spec-time stand-in types.
- **Modules are imported dynamically**, after `console.log` is redirected to
  stderr, so a module's top-level logging can't corrupt stdout.
- **`main.ts` never imports a remote module.** A lock pins the whole module
  graph, including `main.ts`. A remote import added by a newer image would
  be missing from every existing lock, and `--frozen` would fail those tasks.
- **Every `deno run` gets the same permissions** (`DENO_PERMISSIONS`, which
  is `--allow-net=api.openai.com`), so the module loads the same way for
  Validate and Open.
- **Deno tests are skipped** when `deno` isn't on PATH, as in CI. Run them with
  `mise exec deno -- cargo nextest run -p derive-typescript`. Lock tests also fetch
  a package from JSR.

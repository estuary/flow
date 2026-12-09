# control-plane-api

[`oauth-server`](../oauth-server/README.md) describes the optional CIMD/PKCE authorization
service, its dashboard consent contract, and reuse of existing refresh-token
storage.

Service-account API keys are minted by `server/public/graphql/service_accounts.rs`.
Like refresh-token creation, API-key creation rejects access tokens carrying a
capability mask or prefix mask, because the new credential would not preserve
those restrictions. Tenant creation in `server/public/graphql/tenant.rs` also
rejects either restriction before provisioning a tenant. Its `tenant/storage.rs`
helper derives collection and recovery storage mappings. Tenant provisioning,
those mappings, and MSA consent commit together.
`dataPlane` is required and must name an open public plane with ready signing
keys, matching `publicDataPlanes`. Keyless planes are excluded from the tenant
storage mapping as well.
Public AWS planes always use their derived colocated trial bucket; local and
non-AWS planes use the GCS trial bucket. Provision the matching AWS bucket and
permissions before opening a plane for signup.

Storage mapping GraphQL types are in
`server/public/graphql/storage_mappings.rs`.
`FragmentStore.isTrial` and publications use `tenant::storage::trial_stores`:
the collection stores that tenant creation writes for each data plane.
The first entry of `StorageMapping.fragmentStores` is the primary store.

`tenants.rs` provides shared provisioning for GraphQL onboarding and test fixtures;
callers supply tenant metadata and collection and recovery storage mappings.
The GraphQL layer owns signup validation and MSA consent. Legal acceptance in
`server/public/graphql/legal_terms.rs` requires ManageLegal from the requesting
user's direct grants; role grants cannot authorize consent.
`legalCheck(tenant:, type:, version:)` requires CatalogRead anywhere within the tenant
and returns whether it has accepted a matching version. Supply exactly one of
`version.eq` or `version.gte`; consent from a deleted tenant does not carry over
when its name is reused.
`createSandbox` requires EditSandbox and an accepted sandbox agreement for
the current tenant containing `catalogName`, and refuses service accounts.
`sandboxes` requires ViewSandbox on a prefix covering each returned name.
`startSandbox`, `stopSandbox`, and `deleteSandbox` require EditSandbox on the
sandbox's name. `Sandbox.execEndpoint` and `approveSandboxCredential` also
require that the caller created the sandbox: its commands run as one user and
can read one another's tokens. `approveSandboxCredential` refuses restricted
tokens, and requires an accepted sandbox agreement of each tenant its prefix
mask reaches.
`Sandbox.credentials` lists only the approvals the caller made, which are the
ones their commands may name.
`Sandbox.execEndpoint` refuses a missing, expired, or other user's credential
with code `SANDBOX_CREDENTIAL_REFUSED`.

GraphQL terminal authorization failures carry an
`authorization::AuthorizationDenied` source with the required capability bits.
Authorization denial messages omit the internal capability bits.
The schema's `AuthorizationErrors` extension expands them into bundle suggestions
and `FORBIDDEN` error extensions. Custom resolver checks reach this error through
`authorization::authorization_outcome`; snapshot retries remain `ApiError::AuthZRetry`.
`createPublication` and `createDiscover` delegate checks to `publications::submit`
and `discovers::create`, and report the bits of the whole operation on a denial.
Resolvers that hide resource existence replace the denial before response formatting.

`discovers::create` queues discovery with the capture's `autoDiscover.addNewBindings`
policy. Without `autoDiscover`, new bindings default to disabled for live captures
and enabled for new captures.

`publications/submit.rs` authorizes and queues GraphQL publications with a hash
of the expanded draft. The executor verifies it after expansion on every attempt,
before applying runtime defaults. A null hash preserves PostgREST publication
behavior.

`server/public/token_exchange.rs` handles refresh-token exchange and restricted
access-token minting. `mint_restricted_token` requires an unrestricted token,
and refuses masks that a verifier would reject. It takes parsed bundles, and
writes their names into the claims. The `Envelope` extractor parses
a bearer's masks once, through `ControlClaims::parse_subject`, and rejects the
token if they don't parse. Handlers authorize the parsed `Envelope::subject`
through the `Snapshot` (`is_user_authorized`, `user_capability_bits_at`,
`user_reachable_prefixes`), which walks its grants. PostgREST doesn't respect the
access restrictions, so restricted tokens use a nonexistent Postgres role to
prevent PostgREST from accepting the token at all.

`server/authorize_user_{collection,prefix,task}.rs` issue data-plane tokens
for a requested `CapabilityBundle`. Its claim bits (`JournalRead`,
`JournalAppend`, `SpecEdit`) pick the Gazette capabilities
(`server::map_bundle_to_gazette`), and the caller must hold only those bits.
APPLY also requires the full `Admin` bundle to `estuary_support/`
(`server::evaluate_support_apply`). `server/authorize_task.rs` lets a running
task read a collection with `JournalRead` or write it with `JournalAppend`.
Publication (`publications::specs::spec_collection_denials`) and discover
merges require the same bits, so a published spec may run.

`object_store.rs` gets, puts, and deletes objects named by `gs://` or `file://`
URLs. It calls the Cloud Storage XML API with `gcp_auth` credentials, found on
first use of a `gs://` URL. A put is atomic. Build databases
(`publications/builds.rs`) are stored through it.

## Sandboxes

- `sandboxes/mod.rs`: `internal.sandboxes` records. A sandbox is its record
  and, once it has stopped, a snapshot of its `/work`. An ephemeral instance
  hosts it while it's STARTING, RUNNING, or STOPPING. The instance's
  entrypoint is sandbox-init (`crates/sandbox-init`), a gRPC server.
  `Providers` (on `App`) serves a running instance by the record's `provider`
  column, so instances outlive a change of the default provider. The API never
  writes a record's status: it sends `Message`s to the record's controller.
  A record is created STARTING, and its controller starts it.
- `sandboxes/controller.rs`: the `SANDBOX_CONTROLLER` automation, one task per
  record with the record's id. It's the sole writer of status, instance, and
  `snapshot_at`. `next_step` is its pure state machine. It starts and prepares
  an instance and restores the snapshot through sandbox-init, stops a sandbox
  idle past `--sandbox-idle-timeout` (or told to), and snapshots `/work`
  before it terminates the instance. A sandbox whose `/work` is lost, or whose
  instance stays unreachable, is FAILED. An instance whose URL answers 404
  (UNIMPLEMENTED), as a lost Cloud Run instance's does, fails it at once. An agent which runs automations
  requires a default provider (`--sandbox-provider`) and a snapshot store.
- `sandboxes/snapshots.rs`: snapshots as `<id>.tar.gz` under
  `--sandbox-snapshots-root`, a `gs://` or `file://` URL of `object_store.rs`.
  A put of a body over `--sandbox-snapshot-max-mib` stores nothing.
- `sandboxes/provider.rs`: `Provider`, the interface to a host of instances:
  start, prepare, terminate, and the `Endpoint` of an instance's
  sandbox-init. It's implemented by `cloud_run.rs` (production: Cloud Run
  instances through the Admin API, dialed with an invoker's ID token),
  `docker.rs` (local development, which mimics Cloud Run; see
  `local/README.md`), and `fake.rs` (tests, with in-process sandbox-inits).
  Both real providers run `local/sandbox.Dockerfile`'s image, whose
  entrypoint `sandbox-entry` runs sandbox-init in a user and mount namespace
  for rootless Podman.
- `sandboxes/credentials.rs`: approvals of capability and prefix masks for the
  commands of a sandbox. A workspace isn't a security boundary, so an approval
  covers every workspace. Nothing secret is stored.
- `server/public/graphql/sandboxes.rs`: the sandbox queries and mutations.
  `Sandbox.execEndpoint` returns a RUNNING sandbox's endpoint, and mints the
  command's `FLOW_AUTH_TOKEN` from the caller's claims and an approval's
  masks. It reports that approval and when the token expires, so clients
  needn't read them separately. Clients read it for each command, and dial
  sandbox-init themselves.

Tests which need Docker are ignored by default: `tests/sandbox_docker.rs`.

## Development

> **NOTE:** All commands below should be run from inside the Lima VM.

### Applying Changes

Restart the agent API service to pick up changes:

```bash
systemctl --user restart flow-control-agent@flow.service
```

Replace `flow` with the stack name printed by `mise run local:stack-info`.

### Updating the GraphQL Schema

The GraphQL SDL is checked in as `control-plane-api.graphql`. flowctl compiles
its queries against it, and embeds it for `flowctl raw graphql-schema`. After
changing the GraphQL API, regenerate it by running the check test, which
rewrites the file when it has drifted:

```bash
mise exec -- cargo nextest run -p control-plane-api checked_in_sdl_is_current
```

The server also serves its own SDL, unauthenticated, at `GET /api/graphql/schema`.
The OpenAPI spec has entries for both GraphQL routes. They describe the HTTP
envelope only, and defer to the SDL for types.

### Updating sqlx query cache

After adding / modifying SQL queries, regenerate the checked-in sqlx query cache so that offline compilation works:

```bash
cargo sqlx prepare --workspace
```

### Formatting

```bash
cargo fmt -p control-plane-api
```

### Running tests

Run tests with a single thread to avoid concurrent database migration conflicts:

```bash
cargo test -p control-plane-api -- --test-threads=1
```

Tests use `insta` for snapshot testing. To automatically accept updated snapshots (you'll need to run this if you've changed the output of any of the gql operations):

```bash
INSTA_UPDATE=always cargo test -p control-plane-api -- --test-threads=1
```

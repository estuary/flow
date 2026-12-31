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

`server/public/token_exchange.rs` exchanges refresh tokens for access tokens,
which the SQL `generate_access_token` signs. They carry the user claims of a
sign-in session's token (`email`, `phone`, `app_metadata`, `user_metadata`,
`is_anonymous`), but no session claims such as `session_id` or `amr`.
The GraphQL `createRestrictedToken` mutation (`graphql/restricted_tokens.rs`)
mints restricted access tokens, which carry capability and prefix masks and
last at most an hour. They copy the bearer's `email` and `app_metadata`.
The mutation requires an unrestricted user session, and refuses masks that a
verifier would reject. The `Envelope` extractor parses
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

`billing/db.rs` serves GraphQL invoices: frozen invoices and manual bills from
PostgreSQL, plus previews for unfrozen months starting at the later of August
2023 and the tenant's creation month. [`billing-types`](../billing-types/README.md)
calculates previews from Bigtable usage. Reports are read and previews
calculated only for the requested page. Selecting `Invoice.projection` on a
preview returns cumulative end-of-day subtotals and the month-end estimate.
Today and future UTC dates are projected. `Invoice.subtotal` gives the
recorded charges, including when the projection is null because the tenant
had no usage 7 to 14 days ago.

The GraphQL `redeemCoupon` mutation turns a coupon code, which Stripe calls a
promotion code, into customer balance credit. Only codes whose coupon has an
`amount_off`, which must be in USD, and the metadata
`estuary.dev/account_credit=true` are redeemable. Any customer restriction on a
code is ignored. Stripe holds all of the state: the tenant that claimed a coupon
code is in its metadata, and the credit's balance transaction records its ID. If
the credit fails after the claim, the code is used up, so add the credit by hand
in Stripe.

`server/telemetry.rs` defines `export_filter` and the HTTP span for
`/api/graphql`; see the [agent README](../agent/README.md#tracing) for export
configuration. The span records the route, method, response status, verified caller
ID, and original `User-Agent`. Authentication and body rejections are traced too.
Clients continue traces through `x-estuary-traceparent`, which carries a W3C
`traceparent` value; Cloud Run replaces the standard header.

`server/public/graphql/telemetry.rs` traces GraphQL requests and root fields other than introspection fields. Request spans record operation names and GraphQL errors, including their messages, codes, and paths. `AuthZRetry` errors are not recorded, since the handler answers them with a redirect. Some nested resolvers that do I/O or authorization outside a DataLoader use `#[tracing::instrument(name = "Type.field", skip_all)]`. Existing INFO-or-higher spans and events are exported under the request. The extension does not attach query documents, variables, or results. DataLoader batches inherit the HTTP span because loaders are created before GraphQL execution.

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

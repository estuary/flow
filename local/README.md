# Local Stack Architecture & Operations

This directory holds the systemd unit templates and helper scripts that
`mise run local:*` glues together into a working Estuary stack. The interesting
machinery is in `local/systemd/` (unit templates) and `mise/tasks/local/`
(drivers that emit env files and drop-ins, then `systemctl --user start`).

**Scope.** This README is the primary reference for how the local stack is wired.
Keep it current as the stack evolves. Task-specific docs (e.g. `tests/soak/README.md`)
should link to the relevant section here rather than restate it.

> **The one thing to know:** run `mise run local:stack`, then
> `mise run local:stack-info`. Everything below is scoped to *this checkout*
> automatically — you don't compute ports or pick names. `local:stack-info`
> prints this stack's ports, units, and ready-to-paste commands.

## Stacks: many independent platforms on one machine

A **stack** is one instance of the whole local platform (control plane + data
planes), keyed 1:1 to a checkout — the primary clone *or* a linked git worktree.
Multiple stacks run side-by-side on one dev VM, each with its own build
artifacts, database, etcd, fragments, ports, and flowctl profile, so separate
users/agents can develop and QA distinct issues in parallel.

**Every checkout follows identical rules — there is no canonical/special stack.**
Each stack has:

- a **name** = sanitized checkout basename (lowercase, `[^a-z0-9-] → -`,
  ≤ 40 chars; an empty name or one containing the token `cluster` is remapped to
  `stack-<index>`). The primary clone at `~/estuary/flow` is stack **`flow`**;
  a worktree at `.../worktrees/fix-auth` is stack **`fix-auth`**.
- an **index** `i ∈ 0..15` = the lowest free slot in the registry at first use.
  A fresh machine's first checkout (e.g. a CI runner) lands on index 0, but
  allocation is sticky: a sole surviving checkout keeps whatever slot it was
  first given, even after earlier checkouts release theirs.
- a **data plane** named **`local-<name>-cluster`** (exposed as `FLOW_CLUSTER`).

> **Why data planes are named `local-<name>-cluster`, not `<name>-cluster`.** The
> control plane only accepts data-plane names whose last segment starts with a
> known provider token — `local-`, `aws-`, `gcp-`, … (`parse_data_plane_name` in
> `crates/control-plane-api`). So every local data plane must start with `local-`.
> `FLOW_CLUSTER` is what `local:stop` globs on to scope a stack's data-plane
> units; the `cluster`-token ban on names keeps those globs collision-free. (The
> 40-char name cap keeps `broker-local-<name>-cluster` within a 63-char DNS
> label.)

### The registry and `stack-env`

`~/flow-local/stacks.tsv` is the machine-global registry — one line per stack:
`index<TAB>name<TAB>abs-checkout-root`, guarded by `flock ~/flow-local/stacks.lock`.

`mise/tasks/local/stack-env` resolves the current checkout root, looks up or
**allocates on first use** (lowest free index, name = basename), and emits the
stack's `FLOW_*` / `CARGO_TARGET_DIR` / `GOBIN` / `CGO_LDFLAGS` variables. It is
wired into mise's env via `[env] _.source = "./mise/tasks/local/stack-env"` in
`mise.toml`, so those variables are ambient for everything mise runs.

**mise is mandatory (fail-fast).** stack-env is the single source of stack
identity, and it hard-fails on any error (registry unwritable, all 16 indexes
taken) with a one-line actionable message — mise then aborts the command rather
than silently defaulting the env. The happy path is silent; the first allocation
for a checkout prints one line to stderr. Consequently:

- **Inside mise** (`mise run <task>`, `mise exec -- <cmd>`) the env is always
  present. `mise run local:*`, CI, and tests are covered.
- **In a non-mise shell**, wrap commands: `eval "$(mise run local:stack-env)"`
  once, or run under `mise exec -- <cmd>`. Task scripts assert the env is present
  (`ensure_stack_env`) and refuse to run when invoked outside mise.
- **Bare `cargo build`** outside the mise env writes to the checkout's own
  `./target/` — isolated, but slow (no sccache/mold/prebuilt-rocksdb) and
  invisible to the stack's systemd units. Build via mise. (There is deliberately
  no `.cargo/config.toml` pinning `target-dir`: doing so without the rest of the
  env causes fingerprint churn in the shared per-stack dir.)

The first mise use in a fresh worktree allocates its slot (cheap, idempotent,
sticky across stop/start). You release a slot by **deleting the worktree**; it
is reclaimed automatically the next time any checkout starts or stops a stack
(or on demand via `mise run local:stack-prune`).

## The port rule is load-bearing

**`base(i) = 10000 + 1000·i`, index `i ∈ 0..15`.** All ports live in
10000–25999 — entirely below Linux's ephemeral range (32768+), so no port
reservation is needed. The **muscle memory** is that the **last three digits
identify the service uniformly across all stacks** (x0011 is always a Postgres,
x0299 is always plane-0's reactor) and the **thousands digit is the stack index**
(stack 0's agent is 10020, stack 1's is 11020).

Offsets within a stack's 1000-wide block:

| Offset | Service |
| --- | --- |
| +00 / +01 | etcd client / peer |
| +05 | *reserved* — optional per-stack UI origin (see below); the primary UI origin is `http://localhost:3000` |
| +10 / +11 / +12 / +13 | Supabase api / db / studio / mailpit |
| +20 / +21 | agent / config-encryption |
| +25 | bigtable emulator |
| +30 / +31 | dekaf upstream Kafka / KRaft controller |
| +40 | data-plane-controller (dev-facing) |
| +45 | MCP server (`estuary/mcp`'s `local:serve`) |
| +200 + 100·p | data plane `p ∈ 0..7` (`FLOW_PLANE_BASE` = base+200) |

Not stack-scoped: cockpit :9090, and the dashboard/UI origin
`http://localhost:3000` (`FLOW_DASHBOARD_ORIGIN`) — both machine-global.

Within a data plane's 100-wide block: brokers count up from `base+0`; reactors
count *down* from `base+99` (so a single reactor lands on `base+99` — e.g. stack
`flow`'s sole reactor is **10299**); dekaf on `base+50/51/52`; runtime-sidecar
gRPC `base+60` / admin `base+61`; disk-daemon admin `base+62`. `local:data-plane` rejects any base that isn't
one of the stack's 8 valid plane bases (`FLOW_PLANE_BASE + 100·p`).

Dekaf is **opt-in**: `local:stack --dekaf`.

### The dashboard/UI origin is external and global

The dashboard (estuary/ui) is **not part of a stack.** It runs on the developer's
laptop — the Next.js dev-server at `http://localhost:3000` — and reaches a stack
(local or remote) through `mise run vm:port-forward`. So there is one global
`FLOW_DASHBOARD_ORIGIN=http://localhost:3000`. Every origin-sensitive consumer
reads it: the CORS allow-origins on brokers/reactors/agent, Supabase `site_url`,
the flowctl profile `dashboard_url`, and the reactor's `FLOW_DASHBOARD`.

**Escape hatch — a second UI against a second stack.** To run another UI against a
*second* stack concurrently, the convention is that it lives at that stack's
`base+5` (`FLOW_PORT_DASHBOARD`: 10005, 11005, …). Brokers, reactors, and the agent
each allow *two* CORS origins — the global `:3000` and their own `base+5`.
*Known limitation:* Supabase `site_url` is single-valued and stays `:3000`,
so a `base+5` UI's auth redirect still lands on `:3000` — log in via the `:3000` UI.

### Convenience exports (so nobody computes a port)

stack-env exports, in addition to the `FLOW_PORT_*` numbers:

- `FLOW_PG_URL=postgresql://postgres:postgres@localhost:${FLOW_PORT_SUPABASE_DB}/postgres`
- `FLOW_AGENT_URL=http://agent.flow.localhost:${FLOW_PORT_AGENT}`
- `FLOWCTL_PROFILE=${FLOW_STACK_NAME}` — flowctl's `--profile` flag reads this env
  var, so **bare `flowctl` inside a checkout targets that checkout's stack** with
  no flag. An explicit `--profile` still wins.

`SSL_CERT_FILE` is **not** exported ambiently (it would replace the trust store
for unrelated tools). Export it per-command: `export SSL_CERT_FILE=~/flow-local/ca.crt`
(`local:stack-info` prints the line).

## Unit naming: everything is a template instance

All control-plane units are templated on the **stack name**, and data-plane units
on `<dp>-<port>` (dp = `local-<stack>-cluster`), so two stacks never collide in
systemd's machine-global unit namespace:

```
flow-control-plane@<stack>.target
  ├─ flow-supabase@<stack>.service        (db/api/studio/mailpit, edge functions)
  ├─ flow-config-encryption@<stack>.service
  ├─ flow-control-agent@<stack>.service   (agent + config-encryption)
  └─ (bigtable, etcd are their own @<stack> services)

flow-etcd@<stack>.service                 (single-node, per-stack data dir + ports)
flow-bigtable@<stack>.service             (container flow-bigtable-<stack>)
flow-dekaf-kafka@<stack>.service          (container dekaf-kafka-<stack>, host net)

flow-plane@<dp>.target                     one per data plane (dp = local-<stack>-cluster)
  ├─ flow-gazette@<dp>-<port>             broker(s),  base+0..9
  ├─ flow-reactor@<dp>-<port>             reactor(s), base+99..90
  ├─ flow-runtime-sidecar@<dp>            Rust sidecar, base+60 (gRPC) / +61 (admin)
  ├─ flow-disk-daemon@<dp>                root via Docker, socket disk-<base>/disk.sock,
  │                                        mounts under /run/flow-disk-<base>, base+62 (admin)
  ├─ flow-dekaf@<dp>                      Kafka shim,  base+50/51/52 (only with --dekaf)
  └─ flow-plane-link@<dp>                 oneshot: POSTs to agent to register
```

`local:stack` boots the control plane plus a `local-<stack>-cluster` data plane
at `FLOW_PLANE_BASE` with 4 brokers, 1 reactor, and link, then publishes
`ops-catalog/local-view.bundle.json`, waits for the stack to actually serve
(next section), and prints the stack card. Add `--dekaf` for the Kafka shim.

### One package set builds every Rust binary

`build:local-rust` builds agent, bindings, config-encryption,
data-plane-controller, dekaf, disk-daemon, flowctl, and runtime-sidecar in a single `cargo
build`. Every `cargo build` for a local stack goes through it: the
`ExecStartPre` of each `flow-*@.service`, and the Dekaf CI job. Cargo resolves
features over the set of packages you name, and that resolution reaches every
dependency's `-C metadata` hash, so builds naming different sets share no
artifacts. It is a dependency of `local:control-plane`, `local:data-plane`, and
`local:data-plane-controller`, so on a cold checkout it runs once, concurrently
with Supabase's and BigTable's Docker startup, before anything is asked to serve.

Test binaries cannot share the set and are built by `ci:dekaf-e2e-build`. See
`mise/tasks/build/local-rust`, which is where you add a binary.

### Unit state is NOT a readiness signal

Every `flow-*@.service` is `Type=simple` and builds in `ExecStartPre` (cargo/go).
Two consequences that will mislead you if you script against systemd state:

- A unit reports `active` the moment `ExecStart` **forks** — before it binds its
  port. `active` means "launched", not "serving".
- `flow-plane@<dp>.target` aggregates its members with `Wants=`, so the target
  reports `active` even while a member is still in `activating (start-pre)`
  compiling. Through `local:stack` that is brief, since `build:local-rust` ran
  first; starting a unit directly on a cold checkout takes *minutes*.

`local:stack-wait` is a readiness check - it enumerates this stack's
loaded units, maps each to its port or Unix socket, and blocks until all accept
connections:

```bash
mise run local:stack-wait                 # default 900s budget
mise run local:stack-wait --timeout 120
```

`local:stack` runs and blocks on `local:stack-wait` before returning.
Run it directly after restarting individual units.

Useful incantations (stack `flow`, index 0, shown; `local:stack-info` prints the
exact names/ports for your stack):

```bash
systemctl --user list-dependencies flow-control-plane@flow.target
systemctl --user list-dependencies flow-plane@local-flow-cluster.target
journalctl --user -u flow-gazette@local-flow-cluster-10200 -f
journalctl --user -u flow-reactor@local-flow-cluster-10299 -f
journalctl --user -u flow-runtime-sidecar@local-flow-cluster -f

# Sidecar admin surface (loopback only), e.g. raise handler 0 to TRACE:
curl -s localhost:10261/debug/handlers.json | jq
curl -s -X POST localhost:10261/debug/handlers/0/level/trace
```

## Topology is built from drop-ins, not static units

The template units in `local/systemd/` are deliberately minimal — they carry no
ports, binary paths, or specific instances. Tasks write out:

- per-instance **env files** in the flat, shared `~/flow-local/env/`
  (`<svc>-<instance>.env`), each self-contained: the common build/runtime vars
  are inlined into every file (`emit_common_vars` in `mise/tasks/local/lib.sh`),
  so units load exactly **one** env file.
- **drop-ins** under `~/.config/systemd/user/`: `flow-plane@<dp>.target.d/wants-*.conf`
  (`Wants=`) and `flow-<svc>@<i>.service.d/plane.conf` (`PartOf=`/`After=`,
  including the cross-instance link to `flow-etcd@<stack>` /
  `flow-dekaf-kafka@<stack>` / `flow-control-agent@<stack>`).

Binaries are referenced through env vars, not hardcoded paths:
`ExecStart=sh -c 'exec ${CARGO_TARGET_DIR}/debug/agent …'`,
`sh -c 'exec ${GOBIN}/flowctl-go serve consumer'`. `CARGO_TARGET_DIR` is
per-stack (`~/cargo-target/<name>`) and `GOBIN` is `${CARGO_TARGET_DIR}/go-bin`,
so a running stack can only ever execute binaries built from *its own* worktree.

**Unit templates are always re-linked** from the invoking checkout at stack
start (+ `daemon-reload`). Templates are branch-stable but their symlinks live in
a machine-global namespace, so the **most recently started stack's templates
win**; restart other stacks after changing a template. Keep templates minimal to
make divergence rare.

## `local:stop` is cheap; deleting the worktree is what releases a stack

`local:stop` is a stack-scoped guillotine — it stops only *this* stack's units,
removes only this stack's drop-ins, env files, and runtime state
(`~/flow-local/<name>/{etcd,fragments,builds,disk-*}` and `test-tenant-*.env`), and
`reset-failed`s only this stack. It **never** `rm -r ~/.config/systemd/user`,
leaves the shared TLS material and unit template symlinks in place, and
**retains the registry entry, build artifacts, and supabase docker volumes**.

With two stacks up, stopping one leaves the other's units, DB, etcd, fragments,
and flowctl profile untouched. `systemctl --user restart
flow-supabase@<stack>` wipes only that stack's DB (see below).

`flow-plane-link@<dp>.service` has an `ExecStop=` that deletes
`live_specs` + the data plane row from Postgres. That fires whenever the link
service stops — even `systemctl stop flow-plane@<dp>.target`.

`flow-runtime-sidecar@<dp>.service` does not exit on SIGTERM while a V2 task
holds a leader session open, so systemd SIGKILLs it at the 90s stop timeout.
This is intended: flowctl-go controls lifecycle, and only it releases the sidecar.
`flow-reactor@<dp>-<port>.service` and `flow-gazette@<dp>-<port>.service` *also*
won't exit gracefully if they own shards or journals (respectively) that cannot
be handed off to another instance. Delete tasks and collections to speed teardown.

### Release a stack by deleting its worktree

The whole lifecycle is:

```bash
git worktree add ../feature-x     # first mise use here grabs a free slot
# ...develop, mise run local:stack, etc...
git worktree remove ../feature-x  # (or plain rm -rf) — that's the release
```

The removed checkout's slot, build cache, state dir, and Supabase volumes are
reclaimed by `local:stack-prune`, which is idempotent and **runs automatically**
at natural joints (`local:stack` and `local:stop`) so starting work in a *new*
worktree cleans up ones you've deleted. Run it by hand with `mise run local:stack-prune`.

Reclaiming a deleted checkout **stops its orphaned units first**: `git worktree
remove` does not stop a running stack's `systemd --user` units, and handing that
index to a new checkout while they still hold their ports would collide.


## Supabase: first start vs every subsequent start

`flow-supabase@<stack>.service` is unusual. Its `ExecStartPre`s:

1. `supabase start --exclude edge-runtime` (idempotent, starts Docker containers)
2. **If `${FLOW_STACK_DIR}/.supabase-started` exists**, `supabase db reset` —
   wipes and re-applies migrations
3. `touch ${FLOW_STACK_DIR}/.supabase-started`

Then `ExecStart` runs `supabase functions serve` as the foreground process.
`ExecStopPost` runs `supabase stop`. `project_id` and every port come from
`config.toml` `env()` refs resolved against this stack's ambient `FLOW_*` vars,
so the containers are `supabase_db_<stack>`, on Docker network
`supabase_network_<stack>`.

The implication: **every restart after the first one wipes the database.** To
preserve state, delete the sentinel beforehand or don't restart.

## Secrets you might think are real but aren't

- **`super-secret-jwt-token-with-at-least-32-characters-long`** — the Supabase
  CLI's default JWT secret, and a stack's `FLOW_JWT_SECRET` unless
  `${FLOW_STACK_DIR}/jwt-secret` exists. It signs user tokens, the anon key,
  and the `SYSTEM_USER_TOKEN` in `plane-link-*.env` for the
  `support@estuary.dev` system user. Anyone can forge a token of such a stack.
- **`AGE-SECRET-KEY-1UX6ZHA…`** — SOPS age key used by reactor and dekaf; its
  public counterpart `age1z2qskpk…` is the config-encryption `KMS_KEY`.
- **`AGE-SECRET-KEY-15HVSX9…`** — the second SOPS age key, which wraps
  first-class secrets. Only config-encryption holds it (as `SOPS_AGE_KEY` in
  its own env file); its public counterpart `age1x4kj9xj…` is `SECRETS_KMS_KEY`.
- **`AGE-SECRET-KEY-1M3S7XA…`** — the third SOPS age key, which wraps
  data-plane HMAC keys. Only the agent holds it. `local:data-plane` encrypts
  each plane's keys to its public counterpart `age13uwnwn9…` and registers the
  plane with the encrypted document.
- **`key-<data-plane-name>`**, base64 — the HMAC auth key shared by brokers,
  reactors, sidecar, and the agent (e.g. for `local-flow-cluster`, the base64 of
  `key-local-flow-cluster`).

None are real; they're checked into the repo. Assume the same for anything else
hardcoded in mise tasks.

## TLS — one CA, one wildcard, shared across stacks

`mise/tasks/local/tls-cert` generates a single self-signed CA and server cert in
`~/flow-local/` with SAN `DNS:*.flow.localhost,DNS:flow.localhost,IP:127.0.0.1`.
It is **shared by all stacks** (the wildcard covers `broker-<any-dp>.flow.localhost`,
`etcd.flow.localhost`, etc.). `.flow.localhost` resolves to loopback without
`/etc/hosts` (systemd-resolved, RFC 6761). Ports on those hostnames distinguish
stacks.

## Where state lives

Shared (all stacks): `~/flow-local/ca.{crt,key}`, `server.{crt,key}` (TLS);
`~/flow-local/env/*.env` (per-instance env files, filenames carry the
stack/instance); `~/flow-local/stacks.tsv` (registry).

Per stack, under `~/flow-local/<name>/` (= `${FLOW_STACK_DIR}`):

| Path | What |
| --- | --- |
| `etcd/` | Etcd data dir |
| `fragments/<dp>/` | Gazette journal fragments (file-only mode) |
| `builds/` | Catalog builds emitted by the agent |
| `disk-<base>/` | Disk-daemon socket and images of the data plane at `<base>` |
| `test-tenant-<tenant>.env` | flowctl credentials from `local:test-tenant` |
| `sandboxes/<handle>/` | Socket (`init.sock`) of the sandbox-init of each running sandbox container |
| `sandbox-snapshots/` | `/work` snapshots of stopped sandboxes (`<sandbox id>.tar.gz`) |
| `.supabase-started` | Sentinel that triggers `db reset` on next supabase start |

Build artifacts are per-stack too: `~/cargo-target/<name>/` (Rust) and
`~/cargo-target/<name>/go-bin/` (Go). Concurrent `cargo build` in two checkouts
doesn't serialize on a shared target-dir lock. The Go build cache
(`~/cargo-target/.go-build`), `~/.cache/sccache`, and
`~/rocksdb-<version>` stay shared (content-addressed / read-only).

### The compressed build-artifact filesystem (VMs)

Per-stack target dirs are large (20-60G each) and overlap heavily across
checkouts. On dev VMs, `~/cargo-target` is therefore a **compressed,
self-deduplicating btrfs filesystem** on a sparse loopback image
(`~/cargo-target.img`, sized to 50% of the disk): zstd compression plus a
10-minute `duperemove` + `fstrim` timer that collapses shared
extents and punches freed space back into the sparse image. The shared Go build
cache lives under it (`.go-build`), since Go stores it uncompressed and it
compresses well. sccache writes with zstd already, and thus stays off the image.

`mise run bootstrap:cargo-target-fs` (run from `vm:create-post`) sets this up;
it is idempotent and Linux-only. The systemd dedup timer is
`cargo-target-dedupe.timer`.

## flowctl against a stack

`local:control-plane` merges this stack's `agent_url`, `pg_url`,
`dashboard_url`, `config_encryption_url`, and `pg_public_token` into
`~/.config/flowctl/<stack>.json`, preserving any login tokens there.
Because `FLOWCTL_PROFILE=<stack>` is ambient, **bare `flowctl`
inside the checkout targets this stack** — no `--profile` needed.

You must `export SSL_CERT_FILE=~/flow-local/ca.crt` (per command) or you'll see
TLS violations on broker/reactor calls.

## flowctl seals configs only for registered connectors

Publication and discovery don't consult the `connectors` table. The data plane
decides which images a task may run, and a local plane runs any image.
Validation takes a connector's schemas from its own Spec response.

flowctl is the exception. It seals a plaintext endpoint configuration through
config-encryption, using the endpoint schema of the image's `connector_tags`
row. `supabase/seed.sql` seeds only a handful, and **having the image locally
in `docker images` is not enough**. An image with no row fails with a message
written for production:

```
connector image 'ghcr.io/estuary/materialize-sqlite:dev' is unknown to Estuary,
so the endpoint configuration cannot be encrypted. Use a different connector or
reach out to Estuary support for help
```

A task with a `secrets` stanza, or with an already `sops`-wrapped
configuration, is not sealed and needs no row. An unregistered tag of a
registered image is sealed using the schema of that image's default tag.

Otherwise, register the image. See what this stack knows, then add what it doesn't:

```bash
# Make this stack's vars ambient first.
eval "$(mise run local:stack-env)"

# What's registered (and whether its tag job has run):
psql "$FLOW_PG_URL" -c "SELECT c.image_name, t.image_tag,
  t.job_status->>'type' FROM connectors c JOIN connector_tags t
  ON t.connector_id = c.id ORDER BY 1;"

# Register one. NOTE: the image name is passed WITHOUT its tag; the tag is a
# separate second argument and defaults to 'local', NOT 'dev'.
mise exec -- ./local/install-connector.sh ghcr.io/estuary/materialize-sqlite dev
```

Registering queues a `connector_tags` job; the agent asks a public data plane to
run the image and fill in its protocol and endpoint/resource spec schemas.
Wait for that row to reach `success` (a few seconds) before publishing through
flowctl. Until then the endpoint schema is absent and sealing fails.

## Connectors run on the Supabase Docker network

The **reactor** sets `FLOW_NETWORK=supabase_network_<stack>` (per stack), and the
data plane spawns every connector container onto that network — at runtime *and*
at build / discover / Validate time. The control-plane connector factory routes
requests through the data plane, so connectors land on the reactor's network
regardless of the agent's own config. A connector endpoint config can therefore
point straight at this stack's Supabase Postgres (`db:5432` inside the network
— the container-internal port is always 5432 regardless of the host-published port);
other services must be `docker network connect supabase_network_<stack>`'d first.

## Provisioning tenant credentials

`local:test-tenant` provisions through GraphQL `tenantCreate`. For a new tenant,
it waits for `publicDataPlanes` to return an open public plane with ready signing
keys, selects that plane, and submits acceptance of the latest MSA terms ID from
`internal.legal_terms`. The selected user must not already administer a tenant;
use another seeded user to provision an additional tenant. If the tenant already
exists, the task skips provisioning and emits fresh credentials.

```bash
mise run local:test-tenant --tenant acmeCo --user alice@example.com
# Credentials are written to ${FLOW_STACK_DIR}/test-tenant-<tenant>.env
# (the default tenant is 'test'). Source it, then:
source ~/flow-local/<stack>/test-tenant-acmeCo.env
flowctl catalog list        # FLOWCTL_PROFILE is ambient
```

flowctl picks up `FLOW_AUTH_TOKEN` (a refresh token), which takes precedence over
loaded config.

## Driving a local runtime QA loop

Keep the stack stateful while iterating. After changing reactor-side Go or Rust,
a reactor restart is usually enough:

```bash
systemctl --user restart flow-reactor@local-flow-cluster-10299.service
```

A full `local:stop && local:stack` is useful when topology or DB state is
suspect, but it deletes this stack's etcd, fragments, env files, and drop-ins.

Prefer `flowctl` as the primary tool. `flowctl raw gazctl-env --help` generates an
environment for direct `flowctl-go`/`gazctl` interaction with journals/shards.

Status can lag across layers; cross-check reactor logs, connector containers,
Etcd, and the collection/ops journals (use this stack's etcd port — see
`local:stack-info`; stack `flow`'s is 10000):

```bash
journalctl --user -u flow-reactor@local-flow-cluster-10299.service --since '10 min ago' --no-pager
docker ps --filter 'label=task-name=acmeCo/hello-world'

ETCDCTL_API=3 etcdctl --endpoints=http://etcd.flow.localhost:10000 \
  get /flow/local-flow-cluster/items/... -w json | jq -r '.kvs[0].value' | base64 -d | strings | head
```

Capture runtime-v2 runs in the reactor process, so capture work does not appear
in the sidecar's `/debug/handlers.json`.

## Forwarding a stack to your laptop

`mise run vm:port-forward <host> [stack]` is dual-mode (see the task for detail).
With a single stack on the host you can omit `[stack]`. It:

- **remaps** the classic laptop ports to this stack's real ports for
  fixed-address clients (saved psql/Studio/Mailpit bookmarks, dashboard
  dev-server `.env`): laptop `5431→api`, `5432→db`, `5433→studio`, `5434→mailpit`,
  `8675→agent`, `8765→config-enc`. This is the only place classic ports survive,
  and belongs to one stack at a time.
- **identity-forwards** this stack's real ports (api, db, agent, config-enc,
  plane-0 brokers/reactors/sidecar-admin/dekaf, cockpit 9090) for
  advertisement-following clients (`flowctl --profile <stack>` doing data-plane
  work over `*.flow.localhost`).

Use `--no-remap` to forward a second stack alongside (identity sets never
collide; the classic remap set belongs to one stack).

## Sandbox containers

A stack's agent starts each sandbox as a container of `flow-sandbox:local`,
through the Docker sandbox provider
(`crates/control-plane-api/src/sandboxes/docker.rs`). Build the image from
`local/sandbox.Dockerfile` before creating sandboxes, and rebuild it after
that file changes:

```bash
mise run local:sandbox-image
```

The tag is machine-global: the most recent build wins across checkouts.
`local:control-plane` configures the provider in the agent's env file
(`DOCKER_SANDBOX_*`, `SANDBOX_PROVIDER`, `SANDBOX_SNAPSHOTS_ROOT`, and the
`SANDBOX_*_URL` endpoints).
Containers:

- run `flowctl raw sandbox-init` (`crates/sandbox-init`) as PID 1, as the
  image's unprivileged `sandbox` user, which also runs every command,
- bind-mount the directory of this stack's debug `flowctl` at
  `/opt/estuary/bin`, so new containers see each rebuild,
- bind-mount the shared CA (`~/flow-local/ca.crt`) at `/opt/estuary/ca.crt`,
- bind-mount `${FLOW_STACK_DIR}/sandboxes/<handle>/`, where sandbox-init
  listens on `init.sock`,
- have a size-limited tmpfs `/work` (`SANDBOX_SNAPSHOT_MAX_MIB`),
- use the host network, so they reach the stack on its localhost ports,
- are named `sbx-<random>`, a handle which the controller mints for each start.

Clients run commands over gRPC on the socket, so they must run on the host.
The `sandboxExecEndpoint` GraphQL query returns its `unix://` URL and a minted
`FLOW_AUTH_TOKEN` for each command. The `estuary/mcp` server is such a client.

A container lives only while its sandbox runs. The agent's sandbox controllers
stop a sandbox which runs no command for five minutes (`SANDBOX_IDLE_TIMEOUT`).
Stopping saves `/work` to `${FLOW_STACK_DIR}/sandbox-snapshots/` and removes
the container. Starting it (`sandboxStart`) restores `/work` onto a new one.
Containers aren't restarted, so a host reboot or Docker restart fails every
RUNNING sandbox: its container can't be snapshotted, and its `/work` since its
last stop is lost. Containers aren't tied to their stack, so
`supabase db reset` leaves running ones behind.
`docker ps --all --filter name=sbx-` lists those of every stack on the daemon.

A command in a container reaches the stack with flowctl as it does on the host.
Each container's environment has this stack's `FLOW_AGENT_URL`,
`FLOW_DASHBOARD_URL`, and `FLOW_CONFIG_ENCRYPTION_URL`, which flowctl uses in
place of its profile's. Each command also gets its `FLOW_AUTH_TOKEN`.
Commands run with their workspace as `HOME`, so each workspace has its own
flowctl profile, which holds state such as a selected draft. flowctl commands
which call PostgREST (such as `auth roles list`) don't work in a sandbox.

The image's entrypoint concatenates the system's CAs and
`/opt/estuary/ca.crt` into a bundle, and names it in `SSL_CERT_FILE` and its
kin. So flowctl's data-plane calls trust this stack's brokers and reactors,
and the container needs no root.

## MCP development loop

A stack can serve claude.ai or ChatGPT through the MCP server of an
`estuary/mcp` checkout, with sandboxes as local containers. Run each
long-lived piece in its own terminal, such as a tmux window. In this checkout:

```bash
mise run local:funnel           # 1. foreground: public URLs for the MCP server and OAuth
mise run local:sandbox-image    # 2. once per machine
mise run local:stack            # 3. or local:control-plane, if the stack is already up
```

Then, in the `estuary/mcp` checkout, `mise run local:serve --flow <this
checkout>` runs the MCP server on this stack's `FLOW_PORT_MCP`, and
`mise run local:check --flow <this checkout>` reports what is missing, and the
connector URL. That repository's README covers them.

The user of the loop is a dashboard user, because OAuth consent needs a
signed-in dashboard session. Sign up in the dashboard with a magic link (read
it in Mailpit) and create a tenant there. The dashboard has no page for the
sandbox agreement, which sandboxes of a tenant require, so accept it with:

```bash
mise run local:test-tenant --tenant <tenant> --user <email> --sandbox-agreement
```

For a tenant which exists, that task provisions nothing: it accepts the
agreement and writes flowctl credentials for the user.

`local:funnel` uses [Tailscale Funnel](https://tailscale.com/kb/1223/funnel),
so the machine must be on a tailnet whose policy grants it Funnel. Cloudflare
quick tunnels don't work here: their edge blocks claude.ai's requests. While
the task runs:

- `https://<machine>.<tailnet>.ts.net` is the MCP server.
- The same origin is the OAuth issuer. Three of its paths go to the agent: the
  ones an OAuth client needs. Nothing else of the agent's API is exposed.
  The issuer shares the MCP server's origin because ChatGPT looks for issuer
  metadata there, whatever issuer the MCP server names.

It writes the URL to `${FLOW_STACK_DIR}/funnel.env`. Stopping the task turns
Funnel off and removes the file. The URL is the same on every run, so a
connector added once keeps working. The port is fixed, so one stack of a
machine uses Funnel at a time.

The machine's name is public once Funnel has been on: certificate transparency
logs disclose it, and scanners probe it within seconds. A stack signs user
tokens with a secret which is public by default (see "Secrets you might think
are real but aren't"), and a forged token is enough to run commands in a
sandbox. So `local:funnel` generates a random secret at
`${FLOW_STACK_DIR}/jwt-secret` and refuses to run while the stack's agent or
Supabase uses another. A stack reads the secret when it starts. The stack's anon key derives
from the secret, and the dashboard needs it as `VITE_SUPABASE_ANON_KEY`:
`local:control-plane` prints it. Delete the file to return to the default
secret. Keep Funnel off when the loop isn't in use.

`local:control-plane` serves OAuth (`crates/oauth-server`) as the Funnel
issuer, and restarts a running agent whose configuration changed.
Without Funnel, it serves OAuth as `OAUTH_ISSUER` of its shell, if set. The
encryption key is generated once, at `${FLOW_STACK_DIR}/oauth-encryption-key`.

OAuth consent happens in the dashboard (`/oauth/consent`), which runs on the
developer's laptop against a forwarded stack: see "Forwarding a stack to your
laptop".

## Standalone helpers

`local/ops-publication.sh <bundle>` emits the SQL that `local:stack` uses to
publish an ops bundle (targets `ops/dp/public/${FLOW_CLUSTER}`).
`local/install-connector.sh <image> [tag]` adds a connector to this stack's DB,
which flowctl needs to seal the image's endpoint configurations; see
"flowctl seals configs only for registered connectors" above for the failure
it prevents and the tag-argument gotcha.
Both require the ambient `FLOW_*` vars (run inside a mise context).

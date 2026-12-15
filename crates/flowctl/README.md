# Flowctl

**The command line interface for Estuary**

### Installing `flowctl`

**Download the binary for your OS**

- All Mac systems with MacOS 11 (Big Sur) or later, including both Intel and M1
  Macs:
  [Download here](../../../../releases/latest/download/flowctl-multiarch-macos)
- Linux (x86-64 only), all distributions:
  [Download here](../../../../releases/latest/download/flowctl-x86_64-linux)

Make the file executable, rename it, and put it somewhere on your `PATH`, for
example:

```console
chmod +x ~/Downloads/flowctl-multiarch-macos
mv ~/Downloads/flowctl-multiarch-macos /usr/local/bin/flowctl
```

Verify that it's working by running `flowctl --version`.

**Running connectors locally**

Commands such as `flowctl preview`, `raw spec`, and `raw discover` run
connector images on your machine using Docker. Sandboxes without Docker, such
as an agent's on Linux, can set `DOCKER_CLI=bwrap` to run them under
[bubblewrap](https://github.com/containers/bubblewrap) instead, which you can
install with `apt-get install bubblewrap`. Connectors then share the host's
network, `/proc`, and `/dev`, and aren't isolated from the host. `--network`
is ignored.

### Use the `flowctl` CLI:

**Authentication to Estuary**

1. Visit (https://dashboard.estuary.dev/admin) and login.
2. Find the "Access Token" at the bottom of the page, and copy it.
3. Run `flowctl auth token --token <paste-your-token-here>`

You're ready to go!

**Authenticate to a local instance of Flow**

Authenticate as "bob@example.com" with your local control-plane API:

```console
flowctl auth develop
```

Or, grab an access token from the Admin page and pass it in:

```console
flowctl auth develop --token your-access-token
```

**Sealed profiles**

A profile (`~/.config/flowctl/<profile>.json`, selected by `--profile` or
`FLOWCTL_PROFILE`) may be a `sops` document which seals its access token as
`user_access_token_sops`, as Estuary's MCP server returns to agents. flowctl
unseals it on load by running `sops`, found beside flowctl or on `PATH`, which
uses the age key in its default key file. While the token is unchanged,
flowctl writes it back sealed. A restricted token, such as one an agent was
approved for, is never refreshed: it expires, and is approved again.

### Usage

Create a draft and publish specifications

```console
flowctl draft create
flowctl draft author --source ~/estuary/flow/examples/citi-bike/flow.yaml
flowctl draft publish
```

### Tasks which request VMM execution

flowctl runs connectors on your machine ordinarily, ignoring a task's `vmm` and
`egress`. When `local_connector::Router` clears these settings from a request,
it warns once per command. Catalogs, written files and
uploaded specifications keep both as written. See
[Working locally with flowctl](../../docs/connector-vmm/tasks.md#working-locally-with-flowctl).

### Trace context

GraphQL requests carry the `TRACEPARENT` environment value when it is a valid W3C trace context.
Otherwise, flowctl generates one random trace context per invocation and shares it
across its GraphQL requests, logging a warning if the supplied value was malformed.

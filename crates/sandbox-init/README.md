# sandbox-init

The entrypoint and PID 1 of a sandbox instance (a container or VM where AI
agents run commands). It serves the `sandbox.Sandbox` gRPC service
(`go/protocols/sandbox/sandbox.proto`), through which clients run commands and
the control plane snapshots and restores the instance's `/work`. It runs as
`flowctl raw sandbox-init` (`crates/flowctl/src/raw/sandbox_init.rs`), as the
same unprivileged user as the commands it runs. The sandbox image's
entrypoint, `sandbox-entry` (`local/sandbox.Dockerfile`), execs it within a
user and mount namespace, where commands run rootless Podman.

- `serve` (`src/lib.rs`) listens on a Unix socket (Docker, through a
  bind-mounted directory) or a TCP port as plaintext HTTP/2 (`--port`, for
  Cloud Run, whose instances don't set `$PORT`). A Unix socket is created at mode 0o666, because its clients run
  as the host's users. Its clients must send an authority such as
  `localhost`: gRPC's C core (Python's `grpcio`) otherwise sends the socket's
  path, which hyper refuses as malformed.
- `Service` and `State` (`src/lib.rs`) gate each RPC on the instance's
  `Phase`, and track open commands and how long the instance has been idle.
- `src/exec.rs` runs one command. `src/archive.rs` streams a snapshot from GNU
  tar and restores one into it. `src/init.rs` holds the duties of PID 1.

The control plane's sandbox controller
(`crates/control-plane-api/src/sandboxes/controller.rs`) is the client of
Restore and Snapshot. Command clients, such as the `estuary/mcp` server, are
the clients of Exec. They find an instance's endpoint and their command's
`FLOW_AUTH_TOKEN` through the `Sandbox.execEndpoint` GraphQL field.

## Phases

An instance starts Unarmed. Exec and Snapshot are refused with
FAILED_PRECONDITION until a Restore arms it. So a restarted instance, whose
`/work` is gone, can't be mistaken for one which holds the sandbox's work.

- Restore succeeds once per process. A second is refused with ALREADY_EXISTS.
  A failed Restore leaves the instance Broken, which refuses everything.
  A Restore without data arms an empty `/work`.
- Snapshot's first response reports the open commands, and how long the
  instance has been idle. With `if_idle_for_ms`, Snapshot is an atomic idle
  check. The first response is `busy` and also the last when a command is
  open, or the instance has been idle for less than that. Otherwise, as with
  any Snapshot, it fences the instance before it streams the tarball. A fenced
  instance refuses Exec with UNAVAILABLE, so no command changes `/work` once
  it's been taken. Clients retry an UNAVAILABLE, and find the sandbox stopping.

## Exec

The first request is a `Start` with the command, its workspace, its `env`,
and an optional `max_output_bytes`. Later requests carry stdin.

1. `workspace` must match `WORKSPACE_PATTERN` (`is_valid_workspace`), or the
   call fails with INVALID_ARGUMENT. It names a directory under `/work`, which is created if it's missing.
2. The command runs as `bash -lc <command>` in its own process group, with the
   workspace as cwd and `HOME`, and sandbox-init's environment plus `env`.
   `env` may not override `HOME`.
3. A half-close of the requests closes the command's stdin. If the command
   closes its stdin, later stdin is discarded.
4. Each output stream is limited to `max_output_bytes`: its head is sent as
   it's read, and its tail when the command exits (`Limit`). `Exit` counts the
   bytes dropped between them. A `max_output_bytes` over `MAX_OUTPUT_BYTES`
   fails the call with INVALID_ARGUMENT.
5. When the command exits, remaining output is drained for at most the drain
   timeout, because a background process may hold the pipes open. Then `Exit`
   is sent. Background processes keep running.
6. A cancelled call or a protocol error is a hang-up, at any point until
   `Exit` is sent. The command's group is SIGTERMed, given the kill grace to
   exit, then SIGKILLed.

A tonic client hangs up by dropping the call only once its request stream has
ended. Until then, hyper keeps the HTTP/2 stream open to send requests.

## Usage

`src/usage.rs` samples the instance's memory each second, and reports it with
the used and total bytes of `/work` and `/tmp`.

- Each Exec gets a heartbeat, an `ExecResponse` with only `usage`, on the
  heartbeat interval (15s). Its memory peak is of the samples since the
  previous heartbeat. A lost Cloud Run instance can leave a stream open, and
  Cloud Run's front end answers HTTP/2 pings itself, so heartbeats are how
  clients notice the loss.
- sandbox-init logs a `sandbox usage` line on the usage log interval (60s).
  flowctl logs JSON lines at info by default only for sandbox-init
  (`Cli::is_sandbox_init`), and commands don't inherit that. Cloud Logging
  parses the lines into `jsonPayload`, whose fields log-based metrics can use.
- Memory comes from the cgroup v2 controller of `/sys/fs/cgroup` when it has a
  limit, as under Docker's `--memory`, less its inactive file cache.
  Otherwise it's `/proc/meminfo`, which is the VM's own on Cloud Run. Either
  way, tmpfs files count as used: they can't be reclaimed.

## PID 1

sandbox-init installs no handler of SIGTERM, SIGINT, or SIGHUP. The kernel
drops a signal to a namespace's init which has no handler for it, so commands
of the same user can't kill it. It's also non-dumpable, so commands can't
ptrace it or read its memory.

Orphans are re-parented to PID 1, so it reaps them (`init::reap_orphans`).
It reaps only those which aren't its own commands, whose `async_process::Child`
waits for them (`init::spawn` tracks their pids).

Processes run through `async_process`, because the workspace can't enable
tokio's `process` feature.

## Snapshots

A snapshot is a gzipped tarball of `/work`. Files which
change or vanish as tar reads them don't fail it, because background
processes may still be writing. The control plane limits its size, and `/work`
is sized to match (a tmpfs limit under Docker).

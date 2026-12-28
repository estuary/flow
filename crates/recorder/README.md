# recorder

Records the file operations of a RocksDB into a Gazette recovery log, from
which the Go `Player` of `go/gazette/consumer/recoverylog` rebuilds its files.

Go plays back the log of a shard and fences it. It then exports its own
`Recorder`, which records nothing more, and this crate continues from there.
Nothing in production uses the crate yet.

## Key types

- **`State`** is what Go exports: the counterpart of `RecorderState`.
- **`Fsm`** (`fsm.rs`) is the recording half of Go's `FSM`. It's pure: it maps
  file operations to framed bytes of the log, and tracks hints.
- **`Recorder`** (`recorder.rs`) buffers those bytes and appends them, using
  one `publisher::Appender`. `Recorder::sync` awaits their commit.
- **`Recorder::new_env`** (`env.rs`, `env.cpp`) is a RocksDB `Env` which calls
  the `Recorder` after each successful file operation.

## Non-obvious details

- **A fault fails one database,** and not the process. An inconsistent
  operation, a failed append, or a panic faults its `Recorder`. Go's Recorder
  panics instead.
- **A stalled log must be ended by the owner.** Appends to a log which is
  unavailable are retried without limit. Call `Recorder::fault` before closing
  a database whose shard is stopping, or the close may wait too.
- **Databases of a process share RocksDB's background threads,** those of the
  default `Env`. One whose syncs are stalled can hold a thread that another
  needs for its flushes.
- **Open a database once per directory.** Opening it again renames its `LOG`,
  which isn't recorded, and so faults the Recorder.
- **Syncs block RocksDB's threads until an append commits,** and appends run on
  the tokio runtime. So open, sync and *close* a database from
  `spawn_blocking`. Closing waits for background work, which may be syncing.
- **File operations block once 16 MB is uncommitted.**
- **Hints must be stored in the order they're built.** Log which the latest
  hints don't reference may be pruned.

`tests/playback.rs` plays recordings back through a real broker with
`tests/player`, a Go program which takes over a log as a reactor does.

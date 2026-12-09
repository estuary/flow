use crate::{Config, ExecGuard, init, proto, usage};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// Maximum bytes of a single read of the command's stdout or stderr.
const CHUNK_SIZE: usize = 64 << 10;

type Sender = tokio::sync::mpsc::Sender<Result<proto::ExecResponse, tonic::Status>>;

/// The rule of workspace names, as a regular expression.
pub const WORKSPACE_PATTERN: &str = "^[a-z0-9][a-z0-9_-]{0,62}$";

/// Whether `name` matches [`WORKSPACE_PATTERN`]. A valid name is a single,
/// non-hidden path component.
pub fn is_valid_workspace(name: &str) -> bool {
    let bytes = name.as_bytes();
    let Some(first) = bytes.first() else {
        return false;
    };
    bytes.len() <= 63
        && (first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
}

/// Largest `max_output_bytes` of a Start. The tail of each output stream is
/// held in memory and sent as one response, which must fit a gRPC message.
pub const MAX_OUTPUT_BYTES: u64 = 2 << 20;

/// A spawned command, which leads its own process group.
pub(crate) struct Spawned {
    child: init::Child,
    pgid: rustix::process::Pid,
}

pub(crate) fn spawn(
    config: &Config,
    start: &proto::exec_request::Start,
) -> Result<Spawned, tonic::Status> {
    use std::os::unix::process::CommandExt;

    if !is_valid_workspace(&start.workspace) {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid workspace name {:?}: must match {WORKSPACE_PATTERN}",
            start.workspace
        )));
    }
    if start.max_output_bytes > MAX_OUTPUT_BYTES {
        return Err(tonic::Status::invalid_argument(format!(
            "max_output_bytes {} exceeds the maximum of {MAX_OUTPUT_BYTES}",
            start.max_output_bytes
        )));
    }
    let dir = config.work_root.join(&start.workspace);
    std::fs::create_dir_all(&dir).map_err(|err| {
        tonic::Status::internal(format!(
            "failed to create directory {}: {err}",
            dir.display()
        ))
    })?;

    let mut cmd = std::process::Command::new("bash");
    cmd.arg("-lc")
        .arg(&start.command)
        .current_dir(&dir)
        .envs(&start.env)
        .env("HOME", &dir)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        // Its own process group, so that signalling the group reaches
        // background processes the command started, and not sandbox-init.
        .process_group(0);

    let child = init::spawn(&mut cmd)
        .map_err(|err| tonic::Status::internal(format!("failed to spawn bash: {err}")))?;
    let pgid = rustix::process::Pid::from_raw(child.id() as i32).expect("child pid is positive");

    tracing::debug!(pid = child.id(), dir = %dir.display(), "spawned command");
    Ok(Spawned { child, pgid })
}

/// Supervise a spawned command until it exits and its Exit is sent, or the
/// client hangs up. A hang-up terminates the command's process group.
/// Heartbeats are sent until then.
pub(crate) async fn supervise(
    config: std::sync::Arc<Config>,
    samples: std::sync::Arc<std::sync::Mutex<usage::Samples>>,
    spawned: Spawned,
    mut requests: tonic::Streaming<proto::ExecRequest>,
    tx: Sender,
    max_output_bytes: u64,
    _guard: ExecGuard,
) {
    let Spawned { mut child, pgid } = spawned;

    let stdin = child.stdin.take().expect("stdin is piped");
    let stdout = child.stdout.take().expect("stdout is piped");
    let stderr = child.stderr.take().expect("stderr is piped");

    // `feed_stdin` keeps reading requests after the command exits, so that a
    // hang-up during the drain or the Exit send is observed.
    let hang_up = tokio::select! {
        // The client cancelled, or broke the protocol.
        status = feed_stdin(&mut requests, stdin) => status,
        result = report(&config, &mut child, stdout, stderr, &tx, max_output_bytes) => match result {
            Ok(()) => return,
            Err(Closed) => tonic::Status::cancelled("client hung up"),
        },
        Closed = heartbeat(&config, &samples, &tx) => tonic::Status::cancelled("client hung up"),
        () = tx.closed() => tonic::Status::cancelled("client hung up"),
    };
    tracing::debug!(?hang_up, pid = child.id(), "terminating command");

    terminate(&mut child, pgid, config.kill_grace).await;

    // Sent after `terminate`, so that a client which isn't reading responses
    // doesn't delay it. A client which hung up doesn't receive this.
    _ = tx.send(Err(hang_up)).await;
}

/// Write the stdin of requests to the command. A half-close of the requests
/// closes the command's stdin. Returns only an error: the client cancelled or
/// broke the protocol.
async fn feed_stdin(
    requests: &mut tonic::Streaming<proto::ExecRequest>,
    stdin: async_process::ChildStdin,
) -> tonic::Status {
    // None after the command closes its stdin, and later stdin is discarded.
    let mut stdin = Some(stdin);

    loop {
        let request = match requests.message().await {
            Ok(Some(request)) => request,
            Ok(None) => {
                drop(stdin);
                return std::future::pending().await;
            }
            Err(status) => return status,
        };
        if request.start.is_some() {
            return tonic::Status::invalid_argument("Start may be sent only once");
        }
        let Some(pipe) = &mut stdin else {
            continue;
        };
        if let Err(err) = pipe.write_all(&request.stdin).await {
            tracing::debug!(?err, "command closed its stdin");
            stdin = None;
        }
    }
}

/// Sends a heartbeat of usage each `config.heartbeat_interval`.
/// Returns only when the client hangs up.
async fn heartbeat(
    config: &Config,
    samples: &std::sync::Mutex<usage::Samples>,
    tx: &Sender,
) -> Closed {
    let mut since = std::time::Instant::now();
    let mut ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + config.heartbeat_interval,
        config.heartbeat_interval,
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        ticker.tick().await;
        let response = proto::ExecResponse {
            usage: Some(usage::report(config, samples, since)),
            ..Default::default()
        };
        since = std::time::Instant::now();

        if tx.send(Ok(response)).await.is_err() {
            return Closed;
        }
    }
}

/// The client hung up.
struct Closed;

/// Relay the command's stdout and stderr until it exits, drain what remains,
/// and send Exit.
async fn report(
    config: &Config,
    child: &mut init::Child,
    stdout: async_process::ChildOutput,
    stderr: async_process::ChildOutput,
    tx: &Sender,
    max_output_bytes: u64,
) -> Result<(), Closed> {
    let mut limits = [Limit::new(max_output_bytes), Limit::new(max_output_bytes)];

    // Scoped so that `pump` releases `limits` before the tails are sent.
    let status = {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let mut pump = std::pin::pin!(pump_output(stdout, stderr, &mut limits, tx, stop_rx));
        let mut pump_done = false;

        let status = loop {
            tokio::select! {
                status = child.wait() => break status,
                result = pump.as_mut(), if !pump_done => {
                    // The command closed stdout and stderr, but may still be running.
                    () = result?;
                    pump_done = true;
                }
            }
        };
        tracing::debug!(?status, "command exited");

        // Background processes of the command keep running, and may hold
        // stdout or stderr open indefinitely. Reading is bounded. `stop_tx`
        // stops the pump between sends, never within one.
        if !pump_done {
            tokio::select! {
                result = pump.as_mut() => result?,
                () = tokio::time::sleep(config.drain_timeout) => {
                    drop(stop_tx);
                    pump.as_mut().await?;
                }
            }
        }
        status
    };

    let [stdout, stderr] = limits.map(Limit::finish);
    let exit = match status {
        Ok(status) => {
            use std::os::unix::process::ExitStatusExt;
            proto::exec_response::Exit {
                code: status.code(),
                signal: status.signal(),
                stdout_dropped: stdout.1,
                stderr_dropped: stderr.1,
            }
        }
        Err(err) => {
            _ = tx
                .send(Err(tonic::Status::internal(format!(
                    "failed to wait for command: {err}"
                ))))
                .await;
            return Ok(());
        }
    };

    for response in [
        proto::ExecResponse {
            stdout: stdout.0,
            ..Default::default()
        },
        proto::ExecResponse {
            stderr: stderr.0,
            ..Default::default()
        },
        proto::ExecResponse {
            exit: Some(exit),
            ..Default::default()
        },
    ] {
        if response.stdout.is_empty() && response.stderr.is_empty() && response.exit.is_none() {
            continue;
        }
        tx.send(Ok(response)).await.map_err(|_| Closed)?;
    }
    Ok(())
}

/// Read the command's stdout and stderr, sending what `limits` admit.
/// Returns when both are closed, or when `stop` is signalled.
async fn pump_output(
    stdout: async_process::ChildOutput,
    stderr: async_process::ChildOutput,
    limits: &mut [Limit; 2],
    tx: &Sender,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Closed> {
    let (mut stdout, mut stderr) = (Some(stdout), Some(stderr));
    let (mut stdout_chunk, mut stderr_chunk) = (vec![0; CHUNK_SIZE], vec![0; CHUNK_SIZE]);

    while stdout.is_some() || stderr.is_some() {
        let response = tokio::select! {
            n = read_pipe(&mut stdout, &mut stdout_chunk), if stdout.is_some() => {
                match n {
                    Ok(0) | Err(_) => { stdout = None; continue; }
                    Ok(n) => proto::ExecResponse {
                        stdout: limits[0].admit(&stdout_chunk[..n]),
                        ..Default::default()
                    },
                }
            }
            n = read_pipe(&mut stderr, &mut stderr_chunk), if stderr.is_some() => {
                match n {
                    Ok(0) | Err(_) => { stderr = None; continue; }
                    Ok(n) => proto::ExecResponse {
                        stderr: limits[1].admit(&stderr_chunk[..n]),
                        ..Default::default()
                    },
                }
            }
            _ = &mut stop => return Ok(()),
        };

        if response.stdout.is_empty() && response.stderr.is_empty() {
            continue;
        }
        tx.send(Ok(response)).await.map_err(|_| Closed)?;
    }
    Ok(())
}

// Reads from `pipe`, which must be Some.
// The check is deferred to the returned future so that a disabled select! branch,
// whose future is built but never polled, doesn't panic.
async fn read_pipe(
    pipe: &mut Option<async_process::ChildOutput>,
    chunk: &mut [u8],
) -> std::io::Result<usize> {
    pipe.as_mut().expect("pipe is open").read(chunk).await
}

/// Limit of one output stream. It sends a head of the stream as it's read,
/// and holds back a tail which is sent at exit. Bytes between them are dropped.
#[derive(Debug)]
struct Limit {
    head_remaining: u64,
    tail: std::collections::VecDeque<u8>,
    tail_capacity: usize,
    dropped: u64,
}

impl Limit {
    fn new(max_bytes: u64) -> Self {
        if max_bytes == 0 {
            return Self {
                head_remaining: u64::MAX,
                tail: Default::default(),
                tail_capacity: 0,
                dropped: 0,
            };
        }
        let tail_capacity = max_bytes / 2;

        Self {
            head_remaining: max_bytes - tail_capacity,
            tail: Default::default(),
            tail_capacity: tail_capacity as usize,
            dropped: 0,
        }
    }

    /// Admit `data`, returning the part of it which is sent now.
    fn admit(&mut self, data: &[u8]) -> bytes::Bytes {
        let split = (self.head_remaining.min(data.len() as u64)) as usize;
        let (head, rest) = data.split_at(split);
        self.head_remaining -= split as u64;

        if rest.len() >= self.tail_capacity {
            self.dropped += (self.tail.len() + rest.len() - self.tail_capacity) as u64;
            self.tail.clear();
            self.tail.extend(&rest[rest.len() - self.tail_capacity..]);
        } else {
            self.tail.extend(rest);
            let excess = self.tail.len().saturating_sub(self.tail_capacity);
            self.dropped += excess as u64;
            self.tail.drain(..excess);
        }
        bytes::Bytes::copy_from_slice(head)
    }

    /// Return the tail, and the count of dropped bytes.
    fn finish(self) -> (bytes::Bytes, u64) {
        (Vec::from(self.tail).into(), self.dropped)
    }
}

/// Cancel the command: SIGTERM its process group, give it `grace` to exit,
/// then SIGKILL the group and reap the command. A command that's already
/// been reaped gets no grace.
async fn terminate(
    child: &mut init::Child,
    pgid: rustix::process::Pid,
    grace: std::time::Duration,
) {
    if !child.is_finished() {
        signal_group(pgid, rustix::process::Signal::TERM);

        if tokio::time::timeout(grace, child.wait()).await.is_err() {
            tracing::debug!(
                pid = child.id(),
                "command did not exit within its grace period"
            );
        }
    }
    // Always SIGKILL. Background processes may outlive the command's exit.
    signal_group(pgid, rustix::process::Signal::KILL);
    _ = child.wait().await;
}

fn signal_group(pgid: rustix::process::Pid, signal: rustix::process::Signal) {
    match rustix::process::kill_process_group(pgid, signal) {
        // The group has no remaining members.
        Ok(()) | Err(rustix::io::Errno::SRCH) => {}
        Err(err) => tracing::warn!(?err, ?signal, "failed to signal command process group"),
    }
}

#[cfg(test)]
mod test {
    #[test]
    fn test_workspace_names() {
        let names = [
            "a",
            "0",
            "my-ws_1",
            &"a".repeat(63),
            "",
            &"a".repeat(64),
            "-a",
            "_a",
            "A",
            "a.b",
            "a/b",
            "..",
            ".tmp",
            "é",
        ];
        let invalid: Vec<_> = names
            .iter()
            .filter(|name| !super::is_valid_workspace(name))
            .collect();

        insta::assert_debug_snapshot!(invalid, @r#"
        [
            "",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "-a",
            "_a",
            "A",
            "a.b",
            "a/b",
            "..",
            ".tmp",
            "é",
        ]
        "#);
    }

    #[test]
    fn test_output_limit() {
        let mut outcomes = Vec::new();

        for (max, reads) in [
            (0, vec!["hello", " world"]),
            (8, vec!["hello", " world"]),
            (8, vec!["0123456789abcdefghij"]),
            (8, vec!["01", "23", "45", "67", "89", "ab"]),
            (9, vec!["0123456789abcdefghij", "kl"]),
        ] {
            let mut limit = super::Limit::new(max);
            let sent: Vec<_> = reads
                .iter()
                .map(|r| String::from_utf8(limit.admit(r.as_bytes()).to_vec()).unwrap())
                .collect();
            let (tail, dropped) = limit.finish();
            outcomes.push(format!(
                "max {max}: sent {sent:?}, tail {:?}, dropped {dropped}",
                String::from_utf8(tail.to_vec()).unwrap()
            ));
        }
        insta::assert_debug_snapshot!(outcomes, @r#"
        [
            "max 0: sent [\"hello\", \" world\"], tail \"\", dropped 0",
            "max 8: sent [\"hell\", \"\"], tail \"orld\", dropped 3",
            "max 8: sent [\"0123\"], tail \"ghij\", dropped 12",
            "max 8: sent [\"01\", \"23\", \"\", \"\", \"\", \"\"], tail \"89ab\", dropped 4",
            "max 9: sent [\"01234\", \"\"], tail \"ijkl\", dropped 13",
        ]
        "#);
    }
}

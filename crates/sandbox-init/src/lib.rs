//! sandbox-init serves the `sandbox.Sandbox` gRPC service from within a
//! sandbox instance, as its entrypoint. See README.md.

mod archive;
mod exec;
mod init;
mod usage;

pub use exec::{MAX_OUTPUT_BYTES, WORKSPACE_PATTERN, is_valid_workspace};
pub use init::become_init;

use proto_flow::sandbox as proto;
use std::sync::{Arc, Mutex};

/// `Config::default()` is what sandboxes run. Tests shorten its durations
/// and move its roots.
#[derive(Debug, Clone)]
pub struct Config {
    /// Root of the sandbox's working state, which holds workspace directories
    /// and is snapshot and restored.
    pub work_root: std::path::PathBuf,
    /// How long a cancelled command has to exit after SIGTERM, before SIGKILL.
    pub kill_grace: std::time::Duration,
    /// How long to read remaining stdout and stderr after a command exits.
    pub drain_timeout: std::time::Duration,
    /// Volume of temporary state, whose usage is reported.
    pub tmp_root: std::path::PathBuf,
    /// Interval of an Exec's heartbeats.
    pub heartbeat_interval: std::time::Duration,
    /// Interval of logged usage.
    pub usage_log_interval: std::time::Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            work_root: "/work".into(),
            kill_grace: std::time::Duration::from_secs(5),
            drain_timeout: std::time::Duration::from_secs(1),
            tmp_root: "/tmp".into(),
            heartbeat_interval: std::time::Duration::from_secs(15),
            usage_log_interval: std::time::Duration::from_secs(60),
        }
    }
}

/// Where sandbox-init listens.
#[derive(Debug, Clone)]
pub enum Listen {
    /// A Unix socket at this path. A socket already at the path is replaced.
    Unix(std::path::PathBuf),
    /// Plaintext HTTP/2 on this TCP port of all interfaces.
    Tcp(u16),
}

/// Serve the Sandbox service until `shutdown` resolves.
pub async fn serve(
    config: Config,
    listen: Listen,
    shutdown: impl std::future::Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    let service = Service::new(config);
    let sampler = usage::sample(service.config.clone(), service.samples.clone());
    let server = tonic::transport::Server::builder().add_service(
        proto_grpc::sandbox::sandbox_server::SandboxServer::new(service),
    );

    tokio::select! {
        result = listen_and_serve(server, listen, shutdown) => result,
        never = sampler => match never {},
    }
}

async fn listen_and_serve(
    server: tonic::transport::server::Router,
    listen: Listen,
    shutdown: impl std::future::Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    use anyhow::Context;

    match listen {
        Listen::Unix(path) => {
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err).with_context(|| format!("removing {path:?}")),
            }
            // Clients may run as other users, such as the host's user of a
            // container, so the socket is opened to mode 0o666. It's changed
            // after binding rather than through the umask, which is
            // process-wide and would race other threads creating files.
            // Clients already retry until the socket is connectable.
            let listener = tokio::net::UnixListener::bind(&path)
                .with_context(|| format!("binding {path:?}"))?;
            std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o666))
                .with_context(|| format!("opening permissions of {path:?}"))?;
            tracing::info!(socket = ?path, "sandbox-init is serving");

            let incoming = futures::stream::unfold(listener, |listener| async move {
                let accepted = retry_accept(|| listener.accept()).await;
                Some((Ok::<_, std::io::Error>(accepted), listener))
            });
            server
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await?;
        }
        Listen::Tcp(port) => {
            let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
                .await
                .with_context(|| format!("binding port {port}"))?;
            tracing::info!(port, "sandbox-init is serving");

            let incoming = futures::stream::unfold(listener, |listener| async move {
                let accepted = retry_accept(|| listener.accept()).await;

                // tonic sets TCP_NODELAY only on listeners which it binds.
                // Without it, small stdin and output frames wait on Nagle.
                if let Err(err) = accepted.set_nodelay(true) {
                    tracing::warn!(%err, "failed to set TCP_NODELAY");
                }
                Some((Ok::<_, std::io::Error>(accepted), listener))
            });
            server
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await?;
        }
    }
    Ok(())
}

// Accept a connection, retrying failures.
async fn retry_accept<C, A, F>(mut accept: impl FnMut() -> F) -> C
where
    F: std::future::Future<Output = std::io::Result<(C, A)>>,
{
    loop {
        match accept().await {
            Ok((connection, _address)) => return connection,
            Err(err) => {
                tracing::warn!(%err, "failed to accept a connection (will retry)");
                () = tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }
}

/// Service implements `sandbox.Sandbox`.
#[derive(Clone)]
pub struct Service {
    config: Arc<Config>,
    state: Arc<Mutex<State>>,
    samples: Arc<Mutex<usage::Samples>>,
}

impl Service {
    pub fn new(config: Config) -> Self {
        Self {
            config: Arc::new(config),
            state: Arc::new(Mutex::new(State {
                phase: Phase::Unarmed,
                open: 0,
                idle_since: std::time::Instant::now(),
            })),
            samples: Default::default(),
        }
    }
}

/// Phase of a sandbox-init process.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Phase {
    /// Restore hasn't been called.
    Unarmed,
    /// Restore is running.
    Restoring,
    /// Restore succeeded. Exec and Snapshot are served.
    Armed,
    /// Snapshot was called. Snapshot is served, and Exec isn't.
    Fenced,
    /// Restore failed or was cancelled. Nothing is served.
    Broken,
}

/// State of a sandbox-init process.
#[derive(Debug)]
struct State {
    phase: Phase,
    /// Number of open Exec RPCs.
    open: usize,
    /// When `open` last became zero, or Restore completed.
    idle_since: std::time::Instant,
}

impl State {
    fn check_armed(&self) -> Result<(), tonic::Status> {
        match self.phase {
            Phase::Armed | Phase::Fenced => Ok(()),
            Phase::Unarmed | Phase::Restoring => Err(tonic::Status::failed_precondition(
                "sandbox-init is not armed: Restore has not completed",
            )),
            Phase::Broken => Err(tonic::Status::failed_precondition(
                "sandbox-init is not armed: Restore failed",
            )),
        }
    }

    fn begin_exec(&mut self) -> Result<(), tonic::Status> {
        () = self.check_armed()?;

        if self.phase == Phase::Fenced {
            return Err(tonic::Status::unavailable("sandbox is stopping"));
        }
        self.open += 1;
        Ok(())
    }

    fn end_exec(&mut self, now: std::time::Instant) {
        self.open -= 1;
        if self.open == 0 {
            self.idle_since = now;
        }
    }

    /// Returns the first response of a Snapshot. Unless it's `busy`, the
    /// sandbox is now fenced.
    fn begin_snapshot(
        &mut self,
        if_idle_for: Option<std::time::Duration>,
        now: std::time::Instant,
    ) -> Result<proto::SnapshotResponse, tonic::Status> {
        () = self.check_armed()?;

        let idle_for = if self.open == 0 {
            now.saturating_duration_since(self.idle_since)
        } else {
            std::time::Duration::ZERO
        };
        let busy = match if_idle_for {
            Some(if_idle_for) => self.open != 0 || idle_for < if_idle_for,
            None => false,
        };
        if !busy {
            self.phase = Phase::Fenced;
        }
        Ok(proto::SnapshotResponse {
            data: bytes::Bytes::new(),
            open_execs: self.open as u32,
            idle_for_ms: idle_for.as_millis() as u64,
            busy,
        })
    }

    fn begin_restore(&mut self) -> Result<(), tonic::Status> {
        if self.phase != Phase::Unarmed {
            return Err(tonic::Status::already_exists(
                "Restore was already called on this sandbox-init",
            ));
        }
        self.phase = Phase::Restoring;
        Ok(())
    }

    fn end_restore(&mut self, ok: bool, now: std::time::Instant) {
        assert_eq!(self.phase, Phase::Restoring);
        self.phase = if ok { Phase::Armed } else { Phase::Broken };
        self.idle_since = now;
    }
}

/// Counts an open Exec until dropped.
pub(crate) struct ExecGuard(Arc<Mutex<State>>);

impl Drop for ExecGuard {
    fn drop(&mut self) {
        self.0.lock().unwrap().end_exec(std::time::Instant::now());
    }
}

/// Ends a Restore. It fails unless `ok` is set before it's dropped,
/// which covers a cancelled Restore.
struct RestoreGuard {
    state: Arc<Mutex<State>>,
    ok: bool,
}

impl Drop for RestoreGuard {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap()
            .end_restore(self.ok, std::time::Instant::now());
    }
}

type ResponseStream<T> = tokio_stream::wrappers::ReceiverStream<Result<T, tonic::Status>>;
type BoxStream<T> = futures::stream::BoxStream<'static, Result<T, tonic::Status>>;

#[tonic::async_trait]
impl proto_grpc::sandbox::sandbox_server::Sandbox for Service {
    type ExecStream = ResponseStream<proto::ExecResponse>;
    type SnapshotStream = BoxStream<proto::SnapshotResponse>;

    async fn exec(
        &self,
        request: tonic::Request<tonic::Streaming<proto::ExecRequest>>,
    ) -> Result<tonic::Response<Self::ExecStream>, tonic::Status> {
        let mut requests = request.into_inner();

        let start = match requests.message().await? {
            Some(proto::ExecRequest {
                start: Some(start),
                stdin,
            }) if stdin.is_empty() => start,
            Some(_) => {
                return Err(tonic::Status::invalid_argument(
                    "the first ExecRequest must have a Start, and no stdin",
                ));
            }
            None => {
                return Err(tonic::Status::invalid_argument(
                    "requests ended before a Start",
                ));
            }
        };

        () = self.state.lock().unwrap().begin_exec()?;
        let guard = ExecGuard(self.state.clone());

        let spawned = exec::spawn(&self.config, &start)?;
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(exec::supervise(
            self.config.clone(),
            self.samples.clone(),
            spawned,
            requests,
            tx,
            start.max_output_bytes,
            guard,
        ));
        Ok(tonic::Response::new(ResponseStream::new(rx)))
    }

    async fn snapshot(
        &self,
        request: tonic::Request<proto::SnapshotRequest>,
    ) -> Result<tonic::Response<Self::SnapshotStream>, tonic::Status> {
        let proto::SnapshotRequest { if_idle_for_ms } = request.into_inner();
        let if_idle_for = if_idle_for_ms.map(std::time::Duration::from_millis);

        let first = self
            .state
            .lock()
            .unwrap()
            .begin_snapshot(if_idle_for, std::time::Instant::now())?;
        let busy = first.busy;
        let first = futures::stream::once(std::future::ready(Ok(first)));

        if busy {
            return Ok(tonic::Response::new(futures::StreamExt::boxed(first)));
        }
        let rx = archive::snapshot(&self.config)?;
        Ok(tonic::Response::new(futures::StreamExt::boxed(
            futures::StreamExt::chain(first, ResponseStream::new(rx)),
        )))
    }

    async fn restore(
        &self,
        request: tonic::Request<tonic::Streaming<proto::RestoreRequest>>,
    ) -> Result<tonic::Response<proto::RestoreResponse>, tonic::Status> {
        () = self.state.lock().unwrap().begin_restore()?;
        let mut guard = RestoreGuard {
            state: self.state.clone(),
            ok: false,
        };

        () = archive::restore(&self.config, request.into_inner()).await?;
        guard.ok = true;

        Ok(tonic::Response::new(proto::RestoreResponse {}))
    }
}

#[cfg(test)]
mod test {
    use super::{Phase, State, proto};
    use std::time::{Duration, Instant};

    #[test]
    fn test_state_transitions() {
        let t0 = Instant::now();
        let mut state = State {
            phase: Phase::Unarmed,
            open: 0,
            idle_since: t0,
        };
        let mut log = Vec::new();
        let mut step = |state: &mut State, name: &str, result: Result<String, tonic::Status>| {
            log.push(format!(
                "{name}: {:?} -> {:?} (open {})",
                result.map_err(|s| (s.code(), s.message().to_string())),
                state.phase,
                state.open,
            ));
        };
        // Renders the first response of a Snapshot.
        let first = |r: Result<proto::SnapshotResponse, tonic::Status>| {
            r.map(
                |proto::SnapshotResponse {
                     data,
                     open_execs,
                     idle_for_ms,
                     busy,
                 }| {
                    assert!(data.is_empty());
                    format!("open_execs {open_execs}, idle_for_ms {idle_for_ms}, busy {busy}")
                },
            )
        };
        let unit = |r: Result<(), tonic::Status>| r.map(|()| String::new());

        let r = unit(state.begin_exec());
        step(&mut state, "exec while unarmed", r);
        let r = first(state.begin_snapshot(None, t0));
        step(&mut state, "snapshot while unarmed", r);
        let r = unit(state.begin_restore());
        step(&mut state, "restore", r);
        let r = unit(state.begin_restore());
        step(&mut state, "restore again", r);
        let r = unit(state.begin_exec());
        step(&mut state, "exec while restoring", r);
        state.end_restore(true, t0);
        let r = unit(state.begin_exec());
        step(&mut state, "exec", r);
        let r = first(state.begin_snapshot(Some(Duration::ZERO), t0));
        step(&mut state, "snapshot if idle, while open", r);
        state.end_exec(t0 + Duration::from_secs(10));
        let r = first(
            state.begin_snapshot(Some(Duration::from_secs(60)), t0 + Duration::from_secs(30)),
        );
        step(&mut state, "snapshot if idle, too soon", r);
        let r = first(
            state.begin_snapshot(Some(Duration::from_secs(60)), t0 + Duration::from_secs(70)),
        );
        step(&mut state, "snapshot if idle", r);
        let r = unit(state.begin_exec());
        step(&mut state, "exec while fenced", r);
        let r = first(state.begin_snapshot(None, t0 + Duration::from_secs(80)));
        step(&mut state, "snapshot again", r);

        let mut broken = State {
            phase: Phase::Unarmed,
            open: 0,
            idle_since: t0,
        };
        _ = broken.begin_restore();
        broken.end_restore(false, t0);
        let r = unit(broken.begin_exec());
        step(&mut broken, "exec after failed restore", r);
        let r = unit(broken.begin_restore());
        step(&mut broken, "restore after failed restore", r);

        insta::assert_debug_snapshot!(log, @r#"
        [
            "exec while unarmed: Err((FailedPrecondition, \"sandbox-init is not armed: Restore has not completed\")) -> Unarmed (open 0)",
            "snapshot while unarmed: Err((FailedPrecondition, \"sandbox-init is not armed: Restore has not completed\")) -> Unarmed (open 0)",
            "restore: Ok(\"\") -> Restoring (open 0)",
            "restore again: Err((AlreadyExists, \"Restore was already called on this sandbox-init\")) -> Restoring (open 0)",
            "exec while restoring: Err((FailedPrecondition, \"sandbox-init is not armed: Restore has not completed\")) -> Restoring (open 0)",
            "exec: Ok(\"\") -> Armed (open 1)",
            "snapshot if idle, while open: Ok(\"open_execs 1, idle_for_ms 0, busy true\") -> Armed (open 1)",
            "snapshot if idle, too soon: Ok(\"open_execs 0, idle_for_ms 20000, busy true\") -> Armed (open 0)",
            "snapshot if idle: Ok(\"open_execs 0, idle_for_ms 60000, busy false\") -> Fenced (open 0)",
            "exec while fenced: Err((Unavailable, \"sandbox is stopping\")) -> Fenced (open 0)",
            "snapshot again: Ok(\"open_execs 0, idle_for_ms 70000, busy false\") -> Fenced (open 0)",
            "exec after failed restore: Err((FailedPrecondition, \"sandbox-init is not armed: Restore failed\")) -> Broken (open 0)",
            "restore after failed restore: Err((AlreadyExists, \"Restore was already called on this sandbox-init\")) -> Broken (open 0)",
        ]
        "#);
    }
}
